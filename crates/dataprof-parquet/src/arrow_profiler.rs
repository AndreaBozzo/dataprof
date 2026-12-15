use crate::record_batch_analyzer::classify_batch;
use crate::record_batch_analyzer::{BatchRowTracker, in_column_order};
use arrow::array::{Array, ArrayRef, BooleanBufferBuilder, StringArray, make_array};
use arrow::buffer::NullBuffer;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::{Field, Schema};
use arrow::record_batch::RecordBatch;
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataProfilerError, DataSource, DataType, ExecutionMetadata,
    FileFormat, IsoQualityConfig, Locale, MetricPack, PeakMemorySampler, ProgressSink,
    ProgressTracker, QualityDimension, SemanticHints, StopCondition, StopEvaluator,
    TruncationReason, char_len, content_digest::HashingReader,
};
use dataprof_csv::{
    CsvEncoding, CsvParserConfig, CsvTextReader, raw_csv_byte_offset, validate_csv_syntax,
};
use dataprof_metrics::{
    COLUMN_SAMPLE_CAPACITY, CardinalityEstimator, ClassifiedCell, ColumnProfileInput,
    DateTimeAccumulator, ExactNumericAggregates, LexicalTally, NumericAccumulator, ParsedNumber,
    StreamReservoirSampler, TemporalPairTracker, TextLengths, TimelinessClockMode,
    TimelinessTallies, TimelinessWindow, build_column_profile,
};
use dataprof_runtime::{ProfileReport, ReportAssembler, SourceIdentity};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Sample cap for numeric columns (matches SAMPLE_THRESHOLD in stats::numeric)
const NUMERIC_SAMPLE_CAP: usize = COLUMN_SAMPLE_CAPACITY;

/// The source as `arrow-csv` must see it: UTF-8, checked as the bytes stream
/// through, failing with an error that names UTF-8 so the facade reports the
/// same encoding diagnostic as every other CSV route.
///
/// `arrow-csv` checks UTF-8 over a batch's field bytes joined together, then
/// slices fields out unchecked. Two fields that are invalid alone can join into
/// a valid character (`\xCD`, a newline, `\x9C`), and each field then reaches
/// the profile as a `&str` that is not UTF-8 (#963). In a file that is valid
/// UTF-8 as a whole, no ASCII delimiter, quote or line end can fall inside a
/// character, so checking the stream rules that out.
struct Utf8CheckedReader<R> {
    inner: R,
    /// The start of a character the last read cut short, completed by the next.
    pending: Vec<u8>,
    /// Bytes read so far, for the error's position.
    offset: u64,
}

impl<R> Utf8CheckedReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            pending: Vec::with_capacity(4),
            offset: 0,
        }
    }

    fn invalid(&self, at: u64) -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::InvalidData, Utf8Fault { offset: at })
    }
}

/// The fault [`Utf8CheckedReader`] found, kept as a type inside the `io::Error`
/// so the decode path can turn it into the typed encoding error (#1567). The
/// facade's own diagnosis reads a 1 MiB prefix and would miss a fault past it.
#[derive(Debug)]
struct Utf8Fault {
    offset: u64,
}

impl std::fmt::Display for Utf8Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CSV source is not valid UTF-8 at byte {}", self.offset)
    }
}

impl std::error::Error for Utf8Fault {}

/// The byte offset of a [`Utf8CheckedReader`] fault, when `error` is one.
fn utf8_fault_offset(error: &arrow::error::ArrowError) -> Option<u64> {
    match error {
        arrow::error::ArrowError::IoError(_, io) => io
            .get_ref()?
            .downcast_ref::<Utf8Fault>()
            .map(|fault| fault.offset),
        _ => None,
    }
}

impl<R: std::io::Read> std::io::Read for Utf8CheckedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        let start_offset = self.offset;
        self.offset += read as u64;
        if read == 0 {
            if !self.pending.is_empty() {
                return Err(self.invalid(start_offset - self.pending.len() as u64));
            }
            return Ok(0);
        }

        // Finish the character the previous read cut short, if there is one.
        let mut checked = 0;
        if let Some(&lead) = self.pending.first() {
            // Only a valid lead byte is ever held back, so its width is known.
            let width = match lead {
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            };
            let missing = (width - self.pending.len()).min(read);
            self.pending.extend_from_slice(&buf[..missing]);
            checked = missing;
            if self.pending.len() < width {
                return Ok(read);
            }
            if std::str::from_utf8(&self.pending).is_err() {
                let at = start_offset + missing as u64 - self.pending.len() as u64;
                return Err(self.invalid(at));
            }
            self.pending.clear();
        }

        match std::str::from_utf8(&buf[checked..read]) {
            Ok(_) => Ok(read),
            // A character cut by the end of this read: hold its start back.
            Err(error) if error.error_len().is_none() => {
                let tail = checked + error.valid_up_to();
                self.pending.extend_from_slice(&buf[tail..read]);
                Ok(read)
            }
            Err(error) => Err(self.invalid(start_offset + (checked + error.valid_up_to()) as u64)),
        }
    }
}

/// The source, counting the bytes pulled from it.
///
/// The count is shared, so the decode loop can read it between batches while
/// Arrow owns the reader. It sits directly on the file, below the digest and
/// quote tracking, so it is what the file handed over, which is the bytes the
/// profile read: a `MaxBytes` stop is measured against it and
/// `execution.bytes_consumed` reports it.
struct CountingReader<R> {
    inner: R,
    count: Arc<AtomicU64>,
}

impl<R> CountingReader<R> {
    fn new(inner: R) -> (Self, Arc<AtomicU64>) {
        let count = Arc::new(AtomicU64::new(0));
        (
            Self {
                inner,
                count: Arc::clone(&count),
            },
            count,
        )
    }
}

impl<R: std::io::Read> std::io::Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buf)?;
        self.count.fetch_add(read as u64, Ordering::Relaxed);
        Ok(read)
    }
}

/// Translate a source-byte limit without moving the pre-scan reader's cursor.
fn decoded_legacy_prefix_len(
    mut file: &File,
    raw_limit: u64,
    encoding: CsvEncoding,
) -> std::io::Result<u64> {
    let cursor = file.stream_position()?;
    file.rewind()?;
    let mut prefix = CsvTextReader::new(file.by_ref().take(raw_limit), Some(encoding));
    let decoded = std::io::copy(&mut prefix, &mut std::io::sink());
    file.seek(SeekFrom::Start(cursor))?;
    decoded
}

/// Whether `condition` has a `MaxBytes` leaf, so that bytes read, and not
/// only the row cap the decoder already enforces, decide when to stop.
fn has_byte_limit(condition: &StopCondition) -> bool {
    match condition {
        StopCondition::MaxBytes(_) => true,
        StopCondition::Any(conditions) | StopCondition::All(conditions) => {
            conditions.iter().any(has_byte_limit)
        }
        _ => false,
    }
}

/// Whether input is left that holds a record: anything past line ends, which
/// `arrow-csv` skips. Reads at most the blank run and one buffer, and decodes
/// nothing.
fn has_unread_record(reader: &mut impl std::io::BufRead) -> std::io::Result<bool> {
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            return Ok(false);
        }
        if buffer.iter().any(|byte| !matches!(byte, b'\n' | b'\r')) {
            return Ok(true);
        }
        let blank = buffer.len();
        reader.consume(blank);
    }
}

/// Rows the whole file is expected to hold, extrapolated from how many bytes
/// the rows read so far took. Counting the records of the whole file first
/// would be a full extra pass; this keeps a progress percentage without one.
fn estimated_total_rows(rows: usize, bytes_read: u64, file_size_bytes: u64) -> Option<usize> {
    if bytes_read == 0 {
        return None;
    }
    let estimate = u128::from(rows as u64) * u128::from(file_size_bytes) / u128::from(bytes_read);
    Some(usize::try_from(estimate).unwrap_or(usize::MAX).max(rows))
}

/// What a pass with the `csv` crate learns about a file that Arrow cannot
/// report on its own: see [`ArrowProfiler::pre_scan`].
struct CsvPreScan {
    /// Rows whose field count differs from the header, in either direction.
    ragged_row_count: usize,
    /// Width of the widest record, never less than the header width.
    max_fields: usize,
    /// Whether a record exists past the row cap, which is what makes a profile
    /// truncated rather than merely as long as the file.
    has_more_rows: bool,
    /// Whether the file ended inside a quoted field, when the pass reached
    /// the end of the file.
    unterminated_quote: Option<bool>,
}

/// Records shorter than the header, as `(row index, fields present)`.
///
/// `arrow-csv` pads a short record with empty fields, so a decode cannot tell a
/// padded field from an explicit blank one. A `null_values` vocabulary that
/// keeps blank fields as values needs the difference: an explicit blank is a
/// value there, a padded field is a field the record never had.
type ShortRows = Vec<(u64, u32)>;

/// The short records of a file, read beside the decode that needs them.
///
/// It walks the same file with a `csv` reader of its own and is asked for the
/// rows one decoded batch covers, so it never reads past the decode: a row cap
/// or a byte stop ends it where they end the decode, and what it holds at one
/// time is one batch's worth of entries, not one per short row of the file.
struct ShortRowTracker<R: Read> {
    reader: csv::Reader<R>,
    header_width: usize,
    record: csv::ByteRecord,
    next_row: u64,
}

impl<R: Read> ShortRowTracker<R> {
    fn new(builder: &csv::ReaderBuilder, source: R) -> Result<Self, DataProfilerError> {
        let mut reader = builder.from_reader(source);
        let header_width = reader.headers()?.len();
        Ok(Self {
            reader,
            header_width,
            record: csv::ByteRecord::new(),
            next_row: 0,
        })
    }

    /// The short records among the rows from the last call up to `end`
    /// (exclusive), as `(row index, fields present)`.
    fn until(&mut self, end: u64) -> Result<ShortRows, DataProfilerError> {
        let mut short_rows = ShortRows::new();
        while self.next_row < end && self.reader.read_byte_record(&mut self.record)? {
            if self.record.len() < self.header_width {
                short_rows.push((
                    self.next_row,
                    u32::try_from(self.record.len()).unwrap_or(u32::MAX),
                ));
            }
            self.next_row += 1;
        }
        Ok(short_rows)
    }
}

/// Reads an open file from the start with positional reads, so it leaves the
/// handle's own cursor where whoever else reads that handle expects it.
struct PositionalReader {
    file: File,
    position: u64,
}

impl Read for PositionalReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        // `seek_read` moves the cursor on Windows, so put it back for the
        // decode that shares the handle.
        #[cfg(windows)]
        let read = {
            let cursor = (&self.file).stream_position()?;
            let read = std::os::windows::fs::FileExt::seek_read(&self.file, buf, self.position)?;
            (&self.file).seek(SeekFrom::Start(cursor))?;
            read
        };
        #[cfg(unix)]
        let read = std::os::unix::fs::FileExt::read_at(&self.file, buf, self.position)?;
        self.position += read as u64;
        Ok(read)
    }
}

/// A regex that matches no string: with it `arrow-csv` keeps an empty field as
/// the empty string instead of reading it as null.
fn never_null_regex() -> regex::Regex {
    regex::Regex::new(r"[^\s\S]").expect("a fixed pattern")
}

/// `array` with the given rows made null, sharing its values.
fn with_rows_null(array: &ArrayRef, rows: &[usize]) -> Result<ArrayRef, DataProfilerError> {
    let mut bits = BooleanBufferBuilder::new(array.len());
    match array.nulls() {
        Some(validity) => bits.append_buffer(validity.inner()),
        None => bits.append_n(array.len(), true),
    }
    for &row in rows {
        bits.set_bit(row, false);
    }
    let data = array
        .to_data()
        .into_builder()
        .nulls(Some(NullBuffer::new(bits.finish())))
        .build()?;
    Ok(make_array(data))
}

/// Make the fields a short record never had null again, for a decode that kept
/// blank fields as values.
///
/// `batch` holds the rows from `first_row` on, projected to `projection` (the
/// source column index of each of its columns). `short_rows` are the short
/// records among exactly those rows.
fn null_padded_fields(
    batch: RecordBatch,
    first_row: u64,
    projection: &[usize],
    short_rows: &[(u64, u32)],
) -> Result<RecordBatch, DataProfilerError> {
    let mut padded: Vec<Vec<usize>> = vec![Vec::new(); batch.num_columns()];
    for &(row, present) in short_rows {
        for (column, source) in projection.iter().enumerate() {
            if *source >= present as usize {
                padded[column].push((row - first_row) as usize);
            }
        }
    }
    if padded.iter().all(Vec::is_empty) {
        return Ok(batch);
    }
    let columns = batch
        .columns()
        .iter()
        .zip(&padded)
        .map(|(array, rows)| {
            if rows.is_empty() {
                Ok(array.clone())
            } else {
                with_rows_null(array, rows)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(batch.schema(), columns)?)
}

/// Everything one Arrow decode of the file accumulated.
struct CsvDecodeOutcome {
    column_analyzers: std::collections::HashMap<String, ColumnAnalyzer>,
    row_tracker: BatchRowTracker,
    key_tracker: dataprof_runtime::CompositeKeyTracker,
    temporal_pairs: TemporalPairTracker,
    timeliness_window: TimelinessWindow,
    timeliness_clock_mode: TimelinessClockMode,
    total_rows: usize,
    /// Rows `arrow-csv` padded to the schema width, cumulative over the decode.
    /// This is the ragged-row count only when no record is *wider* than the
    /// schema, because Arrow aborts on those instead of counting them.
    padded_rows: usize,
    peak_memory_mb: Option<f64>,
    /// Whether the file ended inside a quoted field, when the decode reached
    /// the end of the file. Arrow stops at a row cap, so it may not have.
    unterminated_quote: Option<bool>,
    /// Lowercase hex SHA-256 of the raw file bytes when enabled and the decode
    /// read through to EOF.
    content_sha256: Option<String>,
    /// Bytes pulled from the file when the decode ended.
    bytes_read: u64,
    /// The reason a stop condition with a byte limit fired after a batch, with
    /// whether a record remained unread when it did. The decode ends at either
    /// way; only a remaining record makes the profile truncated.
    byte_stop: Option<(TruncationReason, bool)>,
}

/// Why an Arrow decode stopped short.
enum CsvDecodeFailure {
    /// A record whose field count does not match the schema. `arrow-csv` pads a
    /// short record only under `with_truncated_rows`, and never accepts a long
    /// one, so this is what tells the caller a `csv`-crate pass has to run.
    FieldCount(arrow::error::ArrowError),
    Other(DataProfilerError),
}

/// Columnar profiler using Apache Arrow for efficient column-oriented processing
pub struct ArrowProfiler {
    batch_size: usize,
    memory_limit_mb: usize,
    csv_config: Option<CsvParserConfig>,
    csv_encoding: Option<CsvEncoding>,
    /// The caller's analysis selection, held whole so a new option reaches
    /// this engine without a field of its own here (#717).
    options: AnalysisOptions,
    /// Whether to hash the raw file bytes in-pass during CSV decoding.
    content_digest: bool,
    /// Where progress events go, one `ChunkProcessed` per decoded batch.
    progress_sink: ProgressSink,
    progress_interval: Duration,
    /// Evaluated after each batch against the rows and bytes read. The row cap
    /// is also bounded in the decoder, at the smaller of this condition's and
    /// the CSV config's; this adds the byte limit.
    stop_condition: StopCondition,
}

impl ArrowProfiler {
    pub fn new() -> Self {
        Self {
            batch_size: 8192, // Default batch size for Arrow
            memory_limit_mb: 512,
            csv_config: None,
            csv_encoding: None,
            options: AnalysisOptions::default(),
            content_digest: true,
            progress_sink: ProgressSink::None,
            progress_interval: Duration::from_millis(500),
            stop_condition: StopCondition::Never,
        }
    }

    /// Report progress to `sink` as the CSV decode reads, at most once per
    /// `interval`: `Started`, `SchemaDetected`, a `ChunkProcessed` per decoded
    /// batch and `Finished`.
    pub fn progress(mut self, sink: ProgressSink, interval: Duration) -> Self {
        self.progress_sink = sink;
        self.progress_interval = interval;
        self
    }

    /// Stop the CSV decode when `condition` fires, checked after each batch.
    ///
    /// The engine evaluates row and byte limits (`MaxRows`, `MaxBytes`, and
    /// `Any` or `All` over them); the facade refuses any other condition
    /// before it gets here. A row cap is also bounded in the decoder, at the
    /// smaller of the condition's and [`CsvParserConfig::max_rows`], so it
    /// stops on the exact row; a byte limit stops after the batch that reaches
    /// it, so it can overshoot by one batch.
    pub fn stop_condition(mut self, condition: StopCondition) -> Self {
        self.stop_condition = condition;
        self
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

    fn update_options(mut self, update: impl FnOnce(AnalysisOptions) -> AnalysisOptions) -> Self {
        self.options = update(std::mem::take(&mut self.options));
        self
    }

    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    pub fn memory_limit_mb(mut self, limit: usize) -> Self {
        self.memory_limit_mb = limit;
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

    pub fn csv_encoding(mut self, encoding: Option<CsvEncoding>) -> Self {
        self.csv_encoding = encoding;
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

    /// The `csv`-crate reader configured the way this profile parses the file,
    /// with the row cap it has to honour.
    fn csv_reader_builder(&self) -> (csv::ReaderBuilder, Option<usize>) {
        let mut builder = csv::ReaderBuilder::new();
        let (has_header, flexible, max_rows) = match self.csv_config {
            Some(ref config) => {
                if let Some(delim) = config.delimiter {
                    builder.delimiter(delim);
                }
                builder.quote(config.quote_char);
                (config.has_header, config.flexible, config.max_rows)
            }
            None => (true, false, None),
        };
        builder.has_headers(has_header);
        // Strict parsing rejects in the pre-scan, one reader earlier than Arrow
        // would, so the caller gets the same field-count diagnostic as every
        // other path instead of Arrow's "incorrect number of fields".
        builder.flexible(flexible);
        (builder, max_rows)
    }

    /// The source wrapped so it reports whether it ended inside a quoted field,
    /// with the delimiter and quote this profile parses it with.
    fn quote_tracked<R: std::io::Read>(&self, reader: R) -> dataprof_csv::QuoteTrackingReader<R> {
        let (delimiter, quote) = match self.csv_config {
            Some(ref config) => (config.delimiter.unwrap_or(b','), config.quote_char),
            None => (b',', b'"'),
        };
        dataprof_csv::QuoteTrackingReader::new(reader, delimiter, quote)
    }

    /// Read the first record and stop: the header row, or, under
    /// `has_header=false`, the first data row, which is what the column count
    /// and the generated `column_N` names come from. Either way this reads one
    /// record rather than the body.
    fn read_headers(&self, mut file: &File) -> Result<csv::StringRecord, DataProfilerError> {
        file.rewind()?;
        let (builder, _) = self.csv_reader_builder();
        let mut reader = builder.from_reader(CsvTextReader::new(file, self.csv_encoding));
        Ok(reader.headers()?.clone())
    }

    /// One `csv`-crate pass over the body, taken only when Arrow cannot answer.
    ///
    /// `arrow-csv` reports the rows it padded, so a file whose records are never
    /// wider than the header needs no pass at all. A wider record is different:
    /// Arrow aborts the scan rather than counting it, and nothing in its output
    /// says how wide the widest record is. That is what this recovers, along
    /// with the ragged count for the same file.
    ///
    /// It is a second read of the file on the engine chosen for speed, so the
    /// cost was measured rather than assumed: on a 123 MB / 2M-row CSV it adds
    /// ~1.4s to a ~6.5s profile, about 18% (best of five, warm cache). Keeping
    /// it off the common path is what #549 was about.
    ///
    /// `max_rows` bounds the pass: the configured row cap, or the rows a
    /// byte-limited decode read when the pass has to describe only those.
    /// `byte_limit` bounds it by bytes, for a pass that finds the width to
    /// decode at: a byte-limited decode ends on the batch that crosses the
    /// limit, so the pass ends on the first batch boundary at or past it
    /// (never short of that batch, at most one batch beyond).
    fn pre_scan(
        &self,
        mut file: &File,
        max_rows: Option<usize>,
        byte_limit: Option<u64>,
    ) -> Result<CsvPreScan, DataProfilerError> {
        file.rewind()?;
        let (builder, _) = self.csv_reader_builder();

        let source = self.quote_tracked(CsvTextReader::new(file, self.csv_encoding));
        let quote_outcome = source.outcome();
        let mut reader = builder.from_reader(source);
        let header_width = reader.headers()?.len();

        let mut ragged_row_count = 0;
        let mut max_fields = header_width;
        // The row cap bounds the count too: a ragged row this profile never
        // reaches is not part of it and must not show up in its report.
        let mut rows_scanned = 0;
        let mut record = csv::ByteRecord::new();
        let mut byte_limit = byte_limit;
        let mut legacy_encoding = self.csv_encoding.filter(|encoding| encoding.is_legacy());
        while max_rows.is_none_or(|max| rows_scanned < max) {
            if rows_scanned > 0
                && rows_scanned % self.batch_size.max(1) == 0
                && let Some(limit) = byte_limit
                && reader.position().byte() >= limit
            {
                // The parser counts decoded bytes. Translate the source limit
                // only on the first boundary that could reach it.
                if let Some(encoding) = legacy_encoding.take() {
                    byte_limit = if limit <= file.metadata()?.len() {
                        Some(decoded_legacy_prefix_len(file, limit, encoding)?)
                    } else {
                        None
                    };
                }
                if byte_limit.is_some_and(|limit| reader.position().byte() >= limit) {
                    break;
                }
            }
            if !reader
                .read_byte_record(&mut record)
                .map_err(|error| self.pre_scan_error(file, error))?
            {
                break;
            }
            rows_scanned += 1;
            if record.len() != header_width {
                ragged_row_count += 1;
                max_fields = max_fields.max(record.len());
            }
        }

        // One record past the cap, read but not counted. It is the only thing
        // that separates a profile cut short from one that reached the end of
        // its file, and the Arrow decode stops at the cap so it will never see
        // this record itself. Strict parsing does not judge it either: a record
        // of the wrong width still proves a row exists past the cap, and the
        // cap bounds what the profile answers for (#757).
        let has_more_rows = max_rows.is_some()
            && match reader.read_byte_record(&mut record) {
                Ok(more) => more,
                Err(error) if matches!(error.kind(), csv::ErrorKind::UnequalLengths { .. }) => true,
                Err(error) => return Err(error.into()),
            };

        Ok(CsvPreScan {
            ragged_row_count,
            max_fields,
            has_more_rows,
            unterminated_quote: quote_outcome.at_end(),
        })
    }

    fn pre_scan_error(&self, mut file: &File, error: csv::Error) -> DataProfilerError {
        let Some(encoding) = self.csv_encoding.filter(|encoding| encoding.is_legacy()) else {
            return error.into();
        };
        let csv::ErrorKind::UnequalLengths {
            pos: Some(position),
            expected_len,
            len,
        } = error.kind()
        else {
            return error.into();
        };

        // The parser stopped on this error, so rewind the same file to translate
        // its position. If the reread fails, keep the parse error.
        let Ok(byte) = file
            .rewind()
            .and_then(|()| raw_csv_byte_offset(BufReader::new(file), encoding, position.byte()))
        else {
            return error.into();
        };
        let message = format!(
            "CSV record {} (line {}, byte: {byte}) has {len} fields, expected {expected_len}",
            position.record(),
            position.line(),
        );
        let mut diagnostic = DataProfilerError::csv_parsing(&message, None);
        if let DataProfilerError::CsvParsingError { source, .. } = &mut diagnostic {
            *source = Some(Box::new(error));
        }
        diagnostic
    }

    /// The tracker of short records for a decode that keeps blank fields as
    /// values: see [`ShortRowTracker`]. Strict parsing refuses a short record
    /// before the decode reads it, so there is nothing to track.
    fn short_row_tracker(
        &self,
        file: &File,
    ) -> Result<Option<ShortRowTracker<impl Read>>, DataProfilerError> {
        let flexible = self
            .csv_config
            .as_ref()
            .is_some_and(|config| config.flexible);
        if !flexible {
            return Ok(None);
        }
        let (builder, _) = self.csv_reader_builder();
        let source = PositionalReader {
            file: file.try_clone()?,
            position: 0,
        };
        let source = CsvTextReader::new(source, self.csv_encoding);
        Ok(Some(ShortRowTracker::new(&builder, source)?))
    }

    /// One Arrow decode of the whole file at a given schema width.
    ///
    /// Restartable on purpose: a record wider than `max_fields` aborts the scan
    /// with [`CsvDecodeFailure::FieldCount`], and the caller retries at the
    /// width a `csv`-crate pass found. Every accumulator is built here so a
    /// retry starts from nothing rather than from half a file.
    #[allow(clippy::too_many_arguments)]
    fn decode_csv(
        &self,
        mut file: &File,
        file_path: &Path,
        header_names: &[String],
        max_fields: usize,
        projection: &[usize],
        projected_header_names: &[String],
        has_header: bool,
        max_rows: Option<usize>,
        track_rows: bool,
        progress: &mut ProgressTracker,
        file_size_bytes: u64,
        keeps_blanks: bool,
    ) -> Result<CsvDecodeOutcome, CsvDecodeFailure> {
        let header_width = header_names.len();
        let mut fields = Vec::with_capacity(max_fields.max(header_width));
        for header in header_names {
            // Always read raw UTF-8 cells so null-token handling, type inference,
            // and reservoir samples use the original CSV text.
            fields.push(Field::new(header, arrow::datatypes::DataType::Utf8, true));
        }
        // `arrow-csv` has no counterpart to `with_truncated_rows` for a row that
        // is *wider* than the schema: it aborts the scan. Widening the schema to
        // the widest record in the file gives those surplus fields somewhere to
        // land; they are projected away below, which truncates a record to
        // header width.
        for overflow in header_width..max_fields {
            fields.push(Field::new(
                format!("__dataprof_overflow_{overflow}"),
                arrow::datatypes::DataType::Utf8,
                true,
            ));
        }
        let schema = Arc::new(Schema::new(fields));

        file.rewind()
            .map_err(|error| CsvDecodeFailure::Other(error.into()))?;
        let (counting, bytes_counter) = CountingReader::new(file);
        let hashing = HashingReader::new(counting, self.hashes_content());
        let digest_outcome = hashing.outcome();
        let text = CsvTextReader::new(hashing, self.csv_encoding);

        // No field at all means the `csv` crate found no record: the file is
        // empty or holds only blank lines, which it skips. Arrow cannot decode
        // against an empty schema: it sizes the field-end buffer by the column
        // count and fails on the first byte it reads, blank or not (#964).
        // There is nothing to decode, so the source is only read through for
        // its quote state.
        let (timeliness_window, timeliness_clock_mode) = TimelinessWindow::from_config(
            &IsoQualityConfig::default(),
            self.options.reference_date(),
        );
        if schema.fields().is_empty() {
            let mut source = self.quote_tracked(text);
            let quote_outcome = source.outcome();
            std::io::copy(&mut source, &mut std::io::sink())
                .map_err(|error| CsvDecodeFailure::Other(error.into()))?;
            let mut memory_sampler = PeakMemorySampler::new();
            memory_sampler.sample_now();
            return Ok(CsvDecodeOutcome {
                column_analyzers: std::collections::HashMap::new(),
                row_tracker: BatchRowTracker::with_exact_limit(
                    self.options.duplicate_rows_exact_limit(),
                ),
                key_tracker: dataprof_runtime::CompositeKeyTracker::new(&self.options),
                temporal_pairs: TemporalPairTracker::new(
                    &self.options.semantic_hints().temporal_pairs,
                ),
                timeliness_window,
                timeliness_clock_mode,
                total_rows: 0,
                padded_rows: 0,
                peak_memory_mb: memory_sampler.peak_mb(),
                unterminated_quote: quote_outcome.at_end(),
                content_sha256: digest_outcome.at_end(),
                bytes_read: bytes_counter.load(Ordering::Relaxed),
                byte_stop: None,
            });
        }
        let mut arrow_builder = ReaderBuilder::new(schema)
            .with_header(has_header)
            .with_batch_size(self.batch_size);
        // `arrow-csv` offsets the end bound by the header row, so a cap at the
        // very top of the range overflows inside its builder. A cap that size
        // cannot bind any file that exists, so it is left unset rather than
        // special-cased further down: the decode then reads to the end, which
        // is what such a cap asks for.
        if let Some(max) = max_rows.filter(|&max| max < usize::MAX) {
            // Bound the decoder rather than slicing what it hands back. Slicing
            // still reads a whole batch first, so a record past the cap that
            // Arrow refuses to decode, one wider than the schema, failed the
            // profile over a row the profile was never going to report (#753).
            arrow_builder = arrow_builder.with_bounds(0, max);
        }
        if let Some(ref config) = self.csv_config {
            if let Some(delim) = config.delimiter {
                arrow_builder = arrow_builder.with_delimiter(delim);
            }
            arrow_builder = arrow_builder
                .with_quote(config.quote_char)
                .with_truncated_rows(config.flexible);
        }
        // A vocabulary that keeps blank fields as values needs them as the
        // empty string, which `arrow-csv` reads as null unless told otherwise.
        let mut short_rows = if keeps_blanks {
            arrow_builder = arrow_builder.with_null_regex(never_null_regex());
            self.short_row_tracker(file)
                .map_err(CsvDecodeFailure::Other)?
        } else {
            None
        };
        let source = self.quote_tracked(text);
        let quote_outcome = source.outcome();
        // The buffer is held here, not inside the Arrow reader, so that after
        // a byte stop the input left over can be looked at without decoding it.
        let mut buffered = std::io::BufReader::new(Utf8CheckedReader::new(source));
        let mut csv_reader = arrow_builder
            .build_buffered(&mut buffered)
            .map_err(|error| classify_arrow_csv_error(file_path, error))?;

        let mut column_analyzers: std::collections::HashMap<String, ColumnAnalyzer> =
            std::collections::HashMap::new();
        let patterns = self.options.include_patterns();
        let quality = self.options.include_quality();
        for name in projected_header_names {
            column_analyzers.insert(
                name.clone(),
                ColumnAnalyzer::with_exact_limit_and_timeliness(
                    self.options.unique_count_exact_limit(name),
                    timeliness_window,
                    patterns,
                    quality,
                ),
            );
        }

        // `with_bounds` already stops at the cap, so nothing here re-applies it.
        let mut total_rows = 0;
        // Full-stream duplicate-row tracking: without it, files whose sample
        // reservoirs are misaligned (any column with nulls) would silently
        // skip the duplicate component of the uniqueness dimension.
        let mut row_tracker =
            BatchRowTracker::with_exact_limit(self.options.duplicate_rows_exact_limit());
        let mut key_tracker = dataprof_runtime::CompositeKeyTracker::new(&self.options);
        let mut temporal_pairs =
            TemporalPairTracker::new(&self.options.semantic_hints().temporal_pairs);
        temporal_pairs.register_columns(projected_header_names);

        let mut memory_sampler = PeakMemorySampler::new();
        // The share of the memory limit the exact distinct sets may hold.
        let exact_sets_budget = self.memory_limit_mb.saturating_mul(1024 * 1024) / 100 * 80;

        // A byte limit is checked after each batch, against what the file has
        // handed over; the row cap is already bounded in the decoder.
        let mut stop_evaluator = has_byte_limit(&self.stop_condition)
            .then(|| StopEvaluator::new(self.stop_condition.clone()));
        let mut bytes_reported = 0u64;
        let mut fired = None;

        for batch_result in csv_reader.by_ref() {
            let mut batch =
                batch_result.map_err(|error| classify_arrow_csv_error(file_path, error))?;

            // Drop overflow and unselected columns before anything observes the
            // batch, so every downstream calculation sees the same projection.
            batch = batch.project(projection).map_err(|error| {
                CsvDecodeFailure::Other(DataProfilerError::arrow_error_from(error))
            })?;

            let first_row = total_rows as u64;
            total_rows += batch.num_rows();
            if let Some(tracker) = short_rows.as_mut() {
                let short = tracker
                    .until(first_row + batch.num_rows() as u64)
                    .map_err(CsvDecodeFailure::Other)?;
                batch = null_padded_fields(batch, first_row, projection, &short)
                    .map_err(CsvDecodeFailure::Other)?;
            }
            let (classified, _) = classify_batch(&batch, self.options.null_values(), &[], &[])
                .map_err(CsvDecodeFailure::Other)?;
            if track_rows {
                row_tracker.observe_batch(&batch, &classified, &[]);
            }
            if key_tracker.is_enabled() {
                let schema = batch.schema();
                let key_fields: Vec<_> = schema
                    .fields()
                    .iter()
                    .zip(&classified)
                    .filter(|(field, _)| key_tracker.contains(field.name()))
                    .map(|(field, array)| {
                        let strings = array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("the CSV decoder emits UTF-8 arrays");
                        (field.name(), strings)
                    })
                    .collect();
                for row in 0..batch.num_rows() {
                    for (name, array) in &key_fields {
                        let value = (!array.is_null(row)).then(|| array.value(row));
                        key_tracker.present_text_field(name, value, false);
                    }
                    key_tracker.finish_row();
                }
            }

            if temporal_pairs.is_enabled() {
                let schema = batch.schema();
                let pair_fields: Vec<_> = schema
                    .fields()
                    .iter()
                    .zip(&classified)
                    .filter(|(field, _)| temporal_pairs.tracks_column(field.name()))
                    .map(|(field, array)| {
                        let strings = array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("the CSV decoder emits UTF-8 arrays");
                        (field.name(), strings)
                    })
                    .collect();
                for row in 0..batch.num_rows() {
                    for (name, array) in &pair_fields {
                        let value = (!array.is_null(row)).then(|| array.value(row));
                        temporal_pairs.record_present_text(name, value);
                    }
                    temporal_pairs.finish_row();
                }
            }

            for (col_idx, column) in classified.iter().enumerate() {
                let schema = batch.schema();
                let field = schema.field(col_idx);

                if let Some(analyzer) = column_analyzers.get_mut(field.name()) {
                    analyzer
                        .process_array(column)
                        .map_err(CsvDecodeFailure::Other)?;
                }
            }

            // The exact distinct sets are what grows with the data; keep them
            // within the memory limit.
            let held: usize = column_analyzers
                .values()
                .map(|analyzer| analyzer.cardinality.budgeted_exact_bytes())
                .sum::<usize>()
                + row_tracker.exact_bytes();
            if held > exact_sets_budget {
                let mut columns =
                    in_column_order(&mut column_analyzers, projected_header_names, |analyzer| {
                        &mut analyzer.cardinality
                    });
                row_tracker.bound_exact_sets(&mut columns, exact_sets_budget);
            }

            // Sample after processing, while the batch and the analyzer state
            // it grew are both resident, so per-batch allocation spikes count
            // toward the peak.
            memory_sampler.sample();

            let bytes_read = bytes_counter.load(Ordering::Relaxed);
            let bytes_in_batch = bytes_read - bytes_reported;
            bytes_reported = bytes_read;
            progress.emit_chunk(
                batch.num_rows(),
                bytes_in_batch,
                estimated_total_rows(total_rows, bytes_read, file_size_bytes),
            );
            if let Some(ref mut evaluator) = stop_evaluator
                && evaluator.update(batch.num_rows() as u64, bytes_in_batch)
            {
                fired = evaluator.truncation_reason();
                break;
            }
        }

        // Padded rows are those of the batches decoded; the look past the stop
        // below reads input but decodes none.
        let padded_rows = csv_reader.truncated_row_count();
        let byte_stop = match fired {
            Some(reason) => {
                // The stop fires on the batch that reaches it, which may be the
                // last one. Only a record still unread makes the profile
                // partial, and the input left over says so without decoding
                // another batch. A row cap that was reached leaves nothing to
                // read by definition; the pre-scan answers for it.
                let capped = max_rows.is_some_and(|max| total_rows >= max);
                let more = !capped
                    && has_unread_record(&mut buffered)
                        .map_err(|error| classify_arrow_csv_error(file_path, error.into()))?;
                Some((reason, more))
            }
            None => None,
        };
        // Every byte the decode pulled from the file, the look included.
        let bytes_read = bytes_counter.load(Ordering::Relaxed);

        memory_sampler.sample_now();
        Ok(CsvDecodeOutcome {
            column_analyzers,
            row_tracker,
            key_tracker,
            temporal_pairs,
            timeliness_window,
            timeliness_clock_mode,
            total_rows,
            // Read after the final flush: the counter is cumulative across
            // flushes, so this is the whole decode's total.
            padded_rows,
            peak_memory_mb: memory_sampler.peak_mb(),
            unterminated_quote: quote_outcome.at_end(),
            content_sha256: digest_outcome.at_end(),
            bytes_read,
            byte_stop,
        })
    }

    pub fn analyze_csv_file(&self, file_path: &Path) -> Result<ProfileReport, DataProfilerError> {
        self.options.null_values().validate()?;
        let file = File::open(file_path)?;
        self.analyze_csv_opened_file(file, file_path)
    }

    /// Profile an already-opened CSV file, using `file_path` only for display
    /// in the report and error messages.
    ///
    /// Every pass rewinds `file` instead of reopening `file_path`, so one
    /// profile reads one file handle even when the path is replaced underneath
    /// it (#1465).
    #[doc(hidden)]
    pub fn analyze_csv_opened_file(
        &self,
        file: File,
        file_path: &Path,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.options.null_values().validate()?;
        if let Some(config) = &self.csv_config {
            validate_csv_syntax(
                self.csv_encoding,
                config.delimiter.unwrap_or(b','),
                config.quote_char,
            )?;
        }
        if self
            .csv_config
            .as_ref()
            .is_some_and(|config| config.trim_whitespace)
        {
            return Err(DataProfilerError::invalid_config(
                "The columnar CSV engine does not trim whitespace from fields",
                "Leave `trim_whitespace` off: no `Profiler` or Python option sets it.",
            ));
        }
        let start = std::time::Instant::now();
        let metadata = file.metadata()?;
        let file_size_bytes = metadata.len();
        let modified_at = dataprof_core::source::file_modified_at(&metadata);
        let _file_size_mb = file_size_bytes as f64 / 1_048_576.0;

        // Only the header is needed up front. What the body looks like comes
        // from the decoder, and from `pre_scan` only when Arrow cannot say.
        let headers = self.read_headers(&file)?;
        let has_header = self
            .csv_config
            .as_ref()
            .is_none_or(|config| config.has_header);

        // Reject duplicate headers before building the name-keyed analyzer map,
        // which would otherwise merge two columns into one profile.
        let header_names: Vec<String> = if has_header {
            let names = headers.iter().map(str::to_string).collect::<Vec<_>>();
            dataprof_core::validate_unique_column_names(&names, "CSV header")?;
            names
        } else {
            (0..headers.len())
                .map(|index| format!("column_{index}"))
                .collect()
        };
        let header_width = header_names.len();
        let options = &self.options;
        let projection = options
            .column_indices(&header_names)?
            .unwrap_or_else(|| (0..header_width).collect());
        let projected_header_names = projection
            .iter()
            .map(|index| header_names[*index].clone())
            .collect::<Vec<_>>();

        // A vocabulary that keeps blank fields as values: the decode keeps them
        // as the empty string, and the fields short records never had are
        // found beside the decode, one batch at a time.
        let keeps_blanks = projected_header_names
            .iter()
            .any(|name| !options.null_values().for_column(name).is_text_null(""));
        // The row cap is the smaller of the CSV config's and the stop
        // condition's: the decoder and the pre-scan bound on it, so a
        // `MaxRows` in the stop condition stops the read at that row too.
        let max_rows = [
            self.csv_config.as_ref().and_then(|config| config.max_rows),
            self.stop_condition
                .max_rows()
                .map(|max| usize::try_from(max).unwrap_or(usize::MAX)),
        ]
        .into_iter()
        .flatten()
        .min();

        let mut progress = ProgressTracker::new(self.progress_sink.clone(), self.progress_interval);
        // The row total comes from the batches, so the start carries none; the
        // chunk events estimate it from the bytes read.
        progress.emit_started(None, Some(file_size_bytes));
        if !header_names.is_empty() {
            progress.emit_schema(&header_names);
        }

        // A row cap makes the decoder's cumulative counter unusable on its own:
        // rows the decoder pads are counted whether or not the cap keeps them.
        // The pre-scan stops at the cap, so it answers exactly, it reads only as
        // far as the cap rather than to the end of the file, and one record
        // further tells the caller whether the profile was cut short.
        //
        // A byte limit changes which rows the profile reaches, which only the
        // decode knows, so the pass waits for it. Running it first would hold
        // the whole capped range to the strict field count, rows the decode
        // never reads, and fail a profile the same limit alone returns.
        let mut scan = match max_rows {
            Some(_) if !has_byte_limit(&self.stop_condition) => {
                Some(self.pre_scan(&file, max_rows, None)?)
            }
            _ => None,
        };

        // Decode optimistically at header width. Arrow reports the rows it pads,
        // so nothing else is needed unless a record turns out to be wider than
        // the schema, the one shape Arrow refuses rather than counts. That
        // refusal is what buys the pre-scan, so a file that needs no repair
        // never pays for one.
        let track_rows = options.include_quality();
        let outcome = loop {
            let max_fields = scan.as_ref().map_or(header_width, |scan| scan.max_fields);
            match self.decode_csv(
                &file,
                file_path,
                &header_names,
                max_fields,
                &projection,
                &projected_header_names,
                has_header,
                max_rows,
                track_rows,
                &mut progress,
                file_size_bytes,
                keeps_blanks,
            ) {
                Ok(outcome) => break outcome,
                Err(CsvDecodeFailure::Other(error)) => return Err(error),
                Err(CsvDecodeFailure::FieldCount(error)) => {
                    if scan.is_some() {
                        // The schema already covers the widest record the `csv`
                        // crate found, so the two parsers disagree on where
                        // records end.
                        return Err(map_arrow_csv_error(file_path, error));
                    }
                    // Strict parsing rejects inside the pre-scan, with the field
                    // counts named. Flexible parsing gets the width to retry at.
                    // A byte-limited decode never reaches past the batch that
                    // crosses the limit, so the width is found over that prefix.
                    let rescan = self.pre_scan(&file, max_rows, self.stop_condition.max_bytes())?;
                    if rescan.max_fields <= header_width {
                        return Err(map_arrow_csv_error(file_path, error));
                    }
                    scan = Some(rescan);
                    // The decode starts over, and so do the rows and bytes the
                    // `Finished` event totals.
                    progress.reset_totals();
                }
            }
        };

        let CsvDecodeOutcome {
            column_analyzers,
            row_tracker,
            key_tracker,
            temporal_pairs,
            timeliness_window,
            timeliness_clock_mode,
            total_rows,
            padded_rows,
            peak_memory_mb,
            unterminated_quote,
            content_sha256,
            bytes_read,
            byte_stop,
        } = outcome;
        let byte_truncation = byte_stop
            .as_ref()
            .filter(|(_, more_rows)| *more_rows)
            .map(|(reason, _)| reason.clone());
        // A scan that stopped on bytes describes the rows it decoded, not the
        // cap or the whole file the pre-scan counted over: count them again,
        // up to the rows read.
        if byte_truncation.is_some() && (scan.is_some() || max_rows.is_some()) {
            scan = Some(self.pre_scan(&file, Some(total_rows), None)?);
        } else if scan.is_none() && max_rows.is_some() {
            // The pass a byte limit deferred: the capped rows, and the record
            // past them that says whether the cap cut the profile short.
            scan = Some(self.pre_scan(&file, max_rows, None)?);
        }
        // The row cap, which the pre-scan answers, and a byte limit, which the
        // decode does: either leaves a record unread.
        let truncated =
            byte_truncation.is_some() || scan.as_ref().is_some_and(|scan| scan.has_more_rows);
        // Either pass that reached the end of the file answers; they read it
        // with the same quote rules. A capped decode can stop short of the end,
        // and the pre-scan that runs under every cap reads one record past it.
        // The answer is withheld for a truncated profile, which never read the
        // record an unclosed quote swallows.
        let unterminated_quote = unterminated_quote
            .or_else(|| scan.as_ref().and_then(|scan| scan.unterminated_quote))
            .filter(|_| !truncated);
        let flexible = self
            .csv_config
            .as_ref()
            .is_some_and(|config| config.flexible);
        if unterminated_quote == Some(true) && !flexible {
            return Err(dataprof_csv::unterminated_quote_error());
        }
        // A pre-scan, where one ran, is the authority: it saw the wide records
        // Arrow aborted on, and it honoured the row cap. Where none ran, no
        // record was wider than the header and no cap applied, so every ragged
        // row is a row Arrow padded.
        let ragged_row_count = scan.map_or(padded_rows, |scan| scan.ragged_row_count);

        // Convert analyzers to column profiles and extract samples
        // Iterate in header order (from schema) to preserve source column ordering
        let effective_packs = options.effective_metric_packs();
        let packs = effective_packs.as_deref();
        let skip_stats = !MetricPack::include_statistics(packs);
        let skip_patterns = !MetricPack::include_patterns(packs);

        let mut column_profiles = Vec::new();
        let mut sample_columns = std::collections::HashMap::new();
        let mut lexical_tallies = std::collections::HashMap::new();
        let mut date_accumulators = std::collections::HashMap::new();

        for name in &projected_header_names {
            if let Some(analyzer) = column_analyzers.get(name) {
                let profile = analyzer.to_column_profile(
                    name.clone(),
                    skip_stats,
                    skip_patterns,
                    options.locale(),
                    options.semantic_hints(),
                );
                column_profiles.push(profile);
                if MetricPack::include_quality(packs) {
                    sample_columns.insert(name.clone(), analyzer.get_sample_values());
                    lexical_tallies.insert(name.clone(), analyzer.lexical.clone());
                    date_accumulators.insert(name.clone(), analyzer.dates.clone());
                }
            }
        }
        let timeliness_tallies = TimelinessTallies {
            columns: date_accumulators,
            pairs: temporal_pairs.finish(),
            clock_mode: timeliness_clock_mode,
            window: timeliness_window,
        };

        let scan_time_ms = start.elapsed().as_millis();
        let num_columns = column_profiles.len();

        // A complete scan read the whole file; a bounded one read what the
        // counter says.
        let bytes_consumed = if truncated {
            bytes_read
        } else {
            file_size_bytes
        };
        let mut execution = ExecutionMetadata::new(total_rows, num_columns, scan_time_ms)
            .with_engine("columnar")
            .with_bytes_consumed(bytes_consumed)
            .with_ragged_row_count(ragged_row_count);
        if let Some(ended_inside_quotes) = unterminated_quote {
            execution = execution.with_unterminated_quote(ended_inside_quotes);
        }
        if let Some(peak_mb) = peak_memory_mb {
            execution = execution.with_memory_peak_mb(peak_mb);
        }
        if truncated {
            // The stop condition's own reason when a byte limit fired; the row
            // cap otherwise.
            if let Some(reason) = byte_truncation {
                execution = execution.with_truncation(reason);
            } else if let Some(max) = max_rows {
                execution = execution.with_truncation(TruncationReason::MaxRows(max as u64));
            }
        }

        // Settle the byte total on what the report records, then finish. Bytes
        // read without a batch to carry them (the look past a byte stop,
        // trailing blank lines) are no chunk: no rows were decoded.
        progress.settle_total_bytes(bytes_consumed);
        progress.emit_finished(truncated);

        let mut assembler = ReportAssembler::new(
            DataSource::File {
                path: file_path.display().to_string(),
                format: FileFormat::Csv,
                size_bytes: file_size_bytes,
                modified_at,
                parquet_metadata: None,
                csv_metadata: None,
            },
            execution,
        )
        .columns(column_profiles)
        .with_row_duplicates(row_tracker.summary())
        .with_composite_keys(key_tracker.summaries()?)
        .with_row_completeness(row_tracker.completeness_summary());

        if !MetricPack::include_quality(packs) {
            // The structural hints bind without a quality sample, so they are
            // applied here as on every other route (#1594).
            assembler = assembler.with_analysis_options(options);
        } else {
            assembler = assembler
                .with_quality_data(sample_columns)
                .with_lexical_tallies(lexical_tallies)
                .with_timeliness_tallies(timeliness_tallies)
                .with_analysis_options(options);
        }
        if !truncated && let Some(digest) = content_sha256 {
            assembler = assembler.with_source_identity(SourceIdentity::with_content_sha256(digest));
        }

        Ok(assembler.build())
    }
}

/// Whether Arrow stopped on a record whose field count the schema cannot hold.
///
/// The one Arrow failure a wider schema can fix, and the only one worth a
/// retry, so both the classifier and the mapper below ask the same question
/// here rather than each spelling out the message Arrow happens to use.
fn is_field_count_error(error: &arrow::error::ArrowError) -> bool {
    is_field_count_error_message(&error.to_string())
}

/// The message half of [`is_field_count_error`], so the phrase Arrow uses is
/// written once and the tests can assert it is *not* what reached the caller.
fn is_field_count_error_message(message: &str) -> bool {
    message.contains("incorrect number of fields")
}

/// Separate the one Arrow error a wider schema can fix from every other one.
fn classify_arrow_csv_error(file_path: &Path, error: arrow::error::ArrowError) -> CsvDecodeFailure {
    if is_field_count_error(&error) {
        return CsvDecodeFailure::FieldCount(error);
    }
    CsvDecodeFailure::Other(map_arrow_csv_error(file_path, error))
}

fn map_arrow_csv_error(file_path: &Path, error: arrow::error::ArrowError) -> DataProfilerError {
    if let Some(offset) = utf8_fault_offset(&error) {
        // The same variant the facade builds for a fault inside its sniff
        // window, so a fault anywhere in the file reports one way.
        let diagnostic = dataprof_csv::diagnose_non_utf8_at(file_path, offset);
        return DataProfilerError::EncodingError {
            path: file_path.display().to_string(),
            detail: diagnostic.detail(),
            guess: diagnostic.guess.to_string(),
        };
    }
    let message = error.to_string();

    if is_field_count_error(&error) {
        let suggestion = format!(
            "The columnar engine sizes its schema from a pre-scan of '{}', so a row Arrow still finds ragged means the two parsers disagree on where records end — most often unbalanced quotes or an embedded newline. Check the quoting of the file near the reported row.",
            file_path.display()
        );
        return DataProfilerError::csv_parsing_with_source(message, suggestion, error);
    }

    DataProfilerError::arrow_with_source(message, error)
}

impl Default for ArrowProfiler {
    fn default() -> Self {
        Self::new()
    }
}

/// Analyzer for the UTF-8 arrays produced by `ArrowProfiler::analyze_csv_file`.
/// Typed Arrow inputs are handled separately by `record_batch_analyzer`.
struct ColumnAnalyzer {
    total_count: usize,
    null_count: usize,
    fingerprint: dataprof_metrics::stats::canonical_value::ColumnFingerprint,
    cardinality: CardinalityEstimator,
    // Numeric statistics
    numeric: NumericAccumulator,
    // Text statistics
    min_length: usize,
    max_length: usize,
    total_length: usize,
    // Reservoir sample for pattern detection and order statistics
    sample_values: StreamReservoirSampler,
    /// Date statistics over every non-null value, independent of the
    /// sample (#1297).
    dates: DateTimeAccumulator,
    /// Lexical facts over every non-null value, independent of the sample:
    /// the column's type, `type_homogeneity`, consistency, precision,
    /// accuracy rules and hint binding counts (#788).
    lexical: LexicalTally,
    patterns: bool,
    quality: bool,
}

impl ColumnAnalyzer {
    fn with_exact_limit_and_timeliness(
        limit: Option<usize>,
        timeliness_window: TimelinessWindow,
        patterns: bool,
        quality: bool,
    ) -> Self {
        Self {
            total_count: 0,
            null_count: 0,
            fingerprint: Default::default(),
            cardinality: CardinalityEstimator::with_exact_limit(limit),
            numeric: NumericAccumulator::new(),
            min_length: usize::MAX,
            max_length: 0,
            total_length: 0,
            sample_values: StreamReservoirSampler::new(NUMERIC_SAMPLE_CAP),
            dates: DateTimeAccumulator::with_timeliness_window(timeliness_window),
            lexical: LexicalTally::new(),
            patterns,
            quality,
        }
    }

    /// Returns the classified cell and parsed numeric token from the tally,
    /// for numeric accumulation and fingerprinting (#1564).
    fn offer_sample<'a>(&mut self, value: &'a str) -> ClassifiedCell<'a> {
        let classified =
            self.lexical
                .record_present_for_packs_classified(value, self.patterns, self.quality);
        self.dates
            .update_present_classified_returning_date(value, classified.class);
        self.sample_values.offer(value);
        classified
    }

    fn process_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        // The CSV reader has an explicit Utf8 schema; reject a violated
        // invariant instead of casting values and losing their original text.
        let strings = array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataProfilerError::MetricsCalculationError {
                message: format!(
                    "Internal error: Arrow CSV profiler expected a Utf8 array, got {}",
                    array.data_type()
                ),
            })?;
        self.total_count += strings.len();
        self.null_count += strings.null_count();
        self.process_string_array(strings);
        Ok(())
    }

    fn process_string_array(&mut self, array: &StringArray) {
        for i in 0..array.len() {
            if !array.is_null(i) {
                let value = array.value(i);
                self.update_text_stats(value);
                self.cardinality.insert(value);

                let classified = self.offer_sample(value);
                // CSV cells always arrive as strings. Keep exact aggregates
                // over every finite number, independent of the sample.
                // NumericAccumulator::update requires finite input, so NaN,
                // infinities, and overflowing literals are excluded here.
                if let Some(number) = ParsedNumber::from_classified(classified) {
                    self.numeric.update_number(number);
                }
                self.fingerprint.update_classified_cell(value, classified);
            }
        }
    }

    /// Exact aggregates over every numeric value processed, independent of the
    /// bounded reservoir sample. `None` when the column saw no numeric values.
    fn exact_numeric_aggregates(&self) -> Option<ExactNumericAggregates> {
        let (min, max) = (self.numeric.min()?, self.numeric.max()?);
        Some(ExactNumericAggregates {
            min,
            max,
            mean: self.numeric.mean(),
            std_dev: self.numeric.sample_std_dev(),
            variance: self.numeric.sample_variance(),
            count: self.numeric.count() as usize,
            min_value: self.numeric.min_value(),
            max_value: self.numeric.max_value(),
        })
    }

    fn update_text_stats(&mut self, value: &str) {
        // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
        let len = char_len(value);
        self.min_length = self.min_length.min(len);
        self.max_length = self.max_length.max(len);
        self.total_length += len;
    }

    fn to_column_profile(
        &self,
        name: String,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        semantic_hints: &SemanticHints,
    ) -> ColumnProfile {
        let data_type = if semantic_hints.is_identifier_column(&name) {
            DataType::Identifier
        } else {
            self.lexical.data_type()
        };
        let avg_length = if self.total_count > self.null_count {
            self.total_length as f64 / (self.total_count - self.null_count) as f64
        } else {
            0.0
        };

        build_column_profile(
            ColumnProfileInput {
                name,
                data_type,
                total_count: self.total_count,
                null_count: self.null_count,
                unique_count: Some(self.cardinality.estimate()),
                unique_count_is_approximate: Some(self.cardinality.is_approximate()),
                unique_count_lower_bound: Some(self.cardinality.distinct_lower_bound()),
                sample_values: self.sample_values.samples(),
                text_lengths: Some(TextLengths {
                    min_length: self.min_length,
                    max_length: self.max_length,
                    avg_length,
                }),
                boolean_counts: None,
                skip_statistics,
                skip_patterns,
                locale,
                exact_numeric: self.exact_numeric_aggregates(),
                exact_date_matches: Some(self.lexical.temporal_match_count()),
                exact_dates: Some(&self.dates),
                exact_lexical: Some(&self.lexical),
                decimal_values: false,
            }
            .with_fingerprint(self.fingerprint.finish(self.total_count, self.null_count)),
        )
    }

    /// Get collected sample values for quality metrics calculation
    fn get_sample_values(&self) -> Vec<String> {
        self.sample_values.samples().to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::ColumnStats;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn column_fingerprint_arrow_csv() {
        let mut analyzer = ColumnAnalyzer::with_exact_limit_and_timeliness(
            None,
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None).0,
            true,
            true,
        );
        analyzer
            .process_array(&StringArray::from(vec![None, Some("1.00")]))
            .unwrap();
        let profile =
            analyzer.to_column_profile("v".into(), true, true, None, &SemanticHints::default());
        assert_eq!(
            profile.fingerprint.as_deref(),
            Some("481db9fedb03926f0426b11cbf2ec0be")
        );
    }

    /// A source that hands out one byte per read, so every multi-byte
    /// character arrives split across reads.
    struct ByteAtATime<'a>(&'a [u8]);

    impl std::io::Read for ByteAtATime<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let Some((&first, rest)) = self.0.split_first() else {
                return Ok(0);
            };
            buf[0] = first;
            self.0 = rest;
            Ok(1)
        }
    }

    fn read_checked(source: impl std::io::Read) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        std::io::Read::read_to_end(&mut Utf8CheckedReader::new(source), &mut out)?;
        Ok(out)
    }

    #[test]
    fn the_checked_reader_passes_utf8_split_across_reads() {
        let text = "a,é\n東京,🦀\n".as_bytes();
        assert_eq!(read_checked(ByteAtATime(text)).unwrap(), text);
        assert_eq!(read_checked(text).unwrap(), text);
    }

    #[test]
    fn the_checked_reader_refuses_what_is_not_utf8() {
        for bytes in [
            // Two fields invalid alone that join into a valid character (#963).
            b"v\n\xCD\n\x9C\n".as_slice(),
            b"a,b\n\xCD,\x9C\n",
            // An invalid byte mid-stream, and a character cut by the end.
            b"a\nJos\xE9\n",
            b"a\n\xE6\x9D",
        ] {
            for error in [
                read_checked(bytes).unwrap_err(),
                read_checked(ByteAtATime(bytes)).unwrap_err(),
            ] {
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
                assert!(error.to_string().contains("UTF-8"), "{error}");
            }
        }
    }

    #[test]
    fn test_arrow_profiler() -> Result<(), DataProfilerError> {
        // Create a test CSV file
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,salary,active")?;
        writeln!(temp_file, "Alice,25,50000.0,true")?;
        writeln!(temp_file, "Bob,30,60000.5,false")?;
        writeln!(temp_file, "Charlie,35,70000.0,true")?;
        temp_file.flush()?;

        // Test Arrow profiler
        let profiler = ArrowProfiler::new();
        let report = profiler.analyze_csv_file(temp_file.path())?;

        assert_eq!(report.column_profiles.len(), 4);

        // Find age column and verify it's detected as numeric
        let age_column = report
            .column_profiles
            .iter()
            .find(|p| p.name == "age")
            .expect("Age column should exist");

        assert_eq!(age_column.total_count, 3);
        assert_eq!(
            age_column.data_type,
            DataType::Integer,
            "age column should be detected as Integer"
        );

        Ok(())
    }

    #[test]
    fn test_memory_peak_is_populated() -> Result<(), DataProfilerError> {
        // Regression for #419: memory_peak_mb was declared but never set,
        // so every report shipped null for a headline instrumentation field.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id,value")?;
        for i in 1..=100 {
            writeln!(temp_file, "{},val_{}", i, i)?;
        }
        temp_file.flush()?;

        let report = ArrowProfiler::new().analyze_csv_file(temp_file.path())?;

        let peak = report
            .execution
            .memory_peak_mb
            .expect("columnar engine must report peak memory");
        assert!(peak > 0.0, "peak memory must be positive, got {peak}");

        Ok(())
    }

    #[test]
    fn test_unique_count_not_capped_for_high_cardinality_csv() -> Result<(), DataProfilerError> {
        // Regression for the columnar hard cap: the Arrow CSV path used to stop
        // counting distinct values at 1,000 and expose that cap as the exact
        // count, wrecking uniqueness-based quality metrics for large columns.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "id")?;
        let rows = 50_000;
        for id in 0..rows {
            writeln!(temp_file, "{}", id)?;
        }
        temp_file.flush()?;

        let profiler = ArrowProfiler::new();
        let report = profiler.analyze_csv_file(temp_file.path())?;

        let id_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "id")
            .expect("id column should exist");

        let unique = id_col.unique_count.expect("unique_count should be present");
        assert_ne!(unique, 1_000, "must not expose the old hard cap as exact");
        let error = (unique as f64 - rows as f64).abs() / rows as f64;
        assert!(error < 0.05, "{rows} distinct ids estimated as {unique}");

        Ok(())
    }

    /// Identifier binding is structural, so it does not need the quality pack:
    /// a CSV file profiled for statistics only binds the hint as the same
    /// data in memory does (#1594).
    #[test]
    fn identifier_hint_binds_without_the_quality_pack() -> Result<(), DataProfilerError> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "x")?;
        writeln!(temp_file, "12")?;
        writeln!(temp_file, "345")?;
        temp_file.flush()?;

        for packs in [
            vec![MetricPack::Statistics],
            vec![MetricPack::Statistics, MetricPack::Quality],
        ] {
            let report = ArrowProfiler::new()
                .metric_packs(packs.clone())
                .semantic_hints(SemanticHints::new(vec![], vec!["x".to_string()]))
                .analyze_csv_file(temp_file.path())?;
            let bindings: Vec<_> = report
                .semantic_hint_bindings
                .iter()
                .map(|b| (b.column.as_str(), b.checked_values, b.matched_values))
                .collect();
            assert_eq!(bindings, [("x", 2, 2)], "{packs:?}");
        }
        Ok(())
    }

    #[test]
    fn test_value_hint_binding_covers_full_stream() -> Result<(), DataProfilerError> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "value")?;
        writeln!(temp_file, "1")?;
        for _ in 0..10_050 {
            writeln!(temp_file, "not-a-number")?;
        }
        temp_file.flush()?;

        let hints = SemanticHints::new(vec!["value".to_string()], vec![]);
        let report = ArrowProfiler::new()
            .semantic_hints(hints)
            .analyze_csv_file(temp_file.path())?;
        let binding = report
            .semantic_hint_bindings
            .iter()
            .find(|binding| binding.column == "value")
            .expect("positive hint binding");

        assert_eq!(binding.checked_values, 10_051);
        assert_eq!(binding.matched_values, 1);
        assert!(binding.exact);
        Ok(())
    }

    #[test]
    fn test_arrow_profiler_csv_with_mixed_columns() -> Result<(), DataProfilerError> {
        // The Arrow CSV profiler reads all columns as Utf8 and then infers types.
        // Numeric-looking Utf8 columns that also have float-typed Arrow data
        // get properly typed. Test with a mixed CSV.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,score")?;
        for i in 1..=20 {
            writeln!(temp_file, "Person{},{}", i, i * 10)?;
        }
        temp_file.flush()?;

        let profiler = ArrowProfiler::new();
        let report = profiler.analyze_csv_file(temp_file.path())?;

        assert_eq!(report.column_profiles.len(), 2);

        let score_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "score")
            .expect("score column should exist");

        assert_eq!(score_col.total_count, 20);

        // Numeric Utf8 columns should now be detected as Integer
        assert_eq!(
            score_col.data_type,
            DataType::Integer,
            "score column should be detected as Integer"
        );

        // Verify numeric stats are computed
        match &score_col.stats {
            ColumnStats::Numeric(n) => {
                assert!((n.min - 10.0).abs() < 0.01, "min should be 10");
                assert!((n.max - 200.0).abs() < 0.01, "max should be 200");
                assert!((n.mean - 105.0).abs() < 0.01, "mean should be 105");
                assert!(n.skewness.is_some(), "skewness should be computed");
                assert!(n.kurtosis.is_some(), "kurtosis should be computed");
            }
            other => panic!("score column should have Numeric stats, got {:?}", other),
        }

        // Verify name column is still String
        let name_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "name")
            .expect("name column should exist");
        assert_eq!(name_col.data_type, DataType::String);

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_numeric_inference_float() -> Result<(), DataProfilerError> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "label,value")?;
        for i in 1..=20 {
            writeln!(temp_file, "item{},{:.2}", i, i as f64 * 1.5)?;
        }
        temp_file.flush()?;

        let profiler = ArrowProfiler::new();
        let report = profiler.analyze_csv_file(temp_file.path())?;

        let value_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "value")
            .expect("value column should exist");

        assert_eq!(
            value_col.data_type,
            DataType::Float,
            "value column with decimals should be detected as Float"
        );
        assert!(
            matches!(&value_col.stats, ColumnStats::Numeric(..)),
            "Float column should have Numeric stats"
        );

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_allows_truncated_rows_when_flexible() -> Result<(), DataProfilerError> {
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30")?;
        temp_file.flush()?;

        let profiler = ArrowProfiler::new().csv_config(CsvParserConfig::default());
        let report = profiler.analyze_csv_file(temp_file.path())?;

        let city_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "city")
            .expect("city column should exist");

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(city_col.total_count, 2);
        assert_eq!(city_col.null_count, 1);
        // Padding the row is the recovery; reporting it is the contract (#470).
        assert_eq!(report.execution.ragged_row_count, Some(1));

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_headerless_csv_keeps_the_first_record() -> Result<(), DataProfilerError>
    {
        let mut temp_file = NamedTempFile::new()?;
        write!(temp_file, "1,Alice\n2,Bob")?;
        temp_file.flush()?;

        let report = ArrowProfiler::new()
            .csv_config(CsvParserConfig::default().has_header(false))
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(0));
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
    fn test_arrow_profiler_recovers_and_counts_extra_fields() -> Result<(), DataProfilerError> {
        // Arrow aborts on a row wider than its schema, so the pre-scan widens
        // the schema and the surplus fields are projected away.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30,Milan,unexpected")?;
        temp_file.flush()?;

        let profiler = ArrowProfiler::new().csv_config(CsvParserConfig::default());
        let report = profiler.analyze_csv_file(temp_file.path())?;

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(1));

        let city_col = report
            .column_profiles
            .iter()
            .find(|p| p.name == "city")
            .expect("city column should exist");
        assert_eq!(city_col.total_count, 2);
        assert_eq!(
            city_col.null_count, 0,
            "the dropped field is the 4th, not city"
        );

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_ragged_count_respects_the_row_cap() -> Result<(), DataProfilerError> {
        // The ragged row sits past the cap, so this profile never reads it and
        // must not report it.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30")?;
        temp_file.flush()?;

        let config = CsvParserConfig {
            max_rows: Some(1),
            ..CsvParserConfig::default()
        };
        let report = ArrowProfiler::new()
            .csv_config(config)
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.ragged_row_count, Some(0));

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_ignores_a_wide_row_past_the_row_cap() -> Result<(), DataProfilerError> {
        // The wide row sits past the cap, so this profile never reads it. Arrow
        // refuses a record wider than its schema, so decoding a whole batch and
        // slicing afterwards failed the profile over a row it was discarding.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30,Milan,unexpected")?;
        temp_file.flush()?;

        let config = CsvParserConfig {
            max_rows: Some(1),
            ..CsvParserConfig::default()
        };
        let report = ArrowProfiler::new()
            .csv_config(config)
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.ragged_row_count, Some(0));
        assert!(matches!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(1))
        ));

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_does_not_truncate_a_file_that_ends_at_the_cap()
    -> Result<(), DataProfilerError> {
        // A cap the file happens to reach exactly is not a truncation, and the
        // row past the cap is the only thing that tells the two apart.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30,Milan")?;
        temp_file.flush()?;

        let config = CsvParserConfig {
            max_rows: Some(2),
            ..CsvParserConfig::default()
        };
        let report = ArrowProfiler::new()
            .csv_config(config)
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 2);
        assert!(
            report.execution.truncation_reason.is_none(),
            "a file of exactly `max_rows` rows was not cut short: {:?}",
            report.execution.truncation_reason
        );

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_truncates_at_a_cap_inside_a_batch() -> Result<(), DataProfilerError> {
        // The cap falls inside a batch, so the decoder has to stop mid-batch
        // and the row count must land on the cap rather than a batch boundary.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        for row in 0..10 {
            writeln!(temp_file, "Name{row},{row},Rome")?;
        }
        temp_file.flush()?;

        let config = CsvParserConfig {
            max_rows: Some(3),
            ..CsvParserConfig::default()
        };
        let report = ArrowProfiler::new()
            .batch_size(4)
            .csv_config(config)
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 3);
        assert!(matches!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(3))
        ));

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_accepts_a_row_cap_at_the_top_of_the_range()
    -> Result<(), DataProfilerError> {
        // `arrow-csv` adds the header offset to the end bound it is given, so
        // handing it `usize::MAX` overflows inside the builder. A cap nothing
        // can reach has to behave as no cap rather than panicking.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Bob,30,Milan")?;
        temp_file.flush()?;

        for has_header in [true, false] {
            let config = CsvParserConfig {
                max_rows: Some(usize::MAX),
                has_header,
                ..CsvParserConfig::default()
            };
            let report = ArrowProfiler::new()
                .csv_config(config)
                .analyze_csv_file(temp_file.path())?;

            // The header row counts as data when it is not a header.
            let expected = if has_header { 2 } else { 3 };
            assert_eq!(report.execution.rows_processed, expected, "{has_header}");
            assert!(
                report.execution.truncation_reason.is_none(),
                "{has_header}: {:?}",
                report.execution.truncation_reason
            );
        }

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_counts_nothing_for_a_rectangular_file() -> Result<(), DataProfilerError>
    {
        // A trailing empty field is a present field. Arrow renders it as null,
        // exactly like a padded one, which is why the count cannot come from
        // Arrow's output — and why this case has to be pinned.
        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,city")?;
        writeln!(temp_file, "Alice,25,Rome")?;
        writeln!(temp_file, "Carol,35,")?;
        temp_file.flush()?;

        let report = ArrowProfiler::new()
            .csv_config(CsvParserConfig::default())
            .analyze_csv_file(temp_file.path())?;

        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.ragged_row_count, Some(0));

        Ok(())
    }

    #[test]
    fn test_arrow_profiler_counts_a_padded_row_from_an_earlier_batch() {
        // The decoder's counter is cumulative across flushes, so a padded row in
        // a batch that is not the last one only survives if the count is read
        // after the final flush rather than off the batch that carried it.
        let mut temp_file = NamedTempFile::new().expect("temp file should be created");
        writeln!(temp_file, "name,age,city").expect("header should write");
        writeln!(temp_file, "Alice,25").expect("ragged row should write");
        for row in 0..6 {
            writeln!(temp_file, "Name{row},{row},Rome").expect("row should write");
        }
        temp_file.flush().expect("temp file should flush");

        let report = ArrowProfiler::new()
            .batch_size(2)
            .csv_config(CsvParserConfig::default())
            .analyze_csv_file(temp_file.path())
            .expect("flexible parsing should pad the ragged row");

        assert_eq!(report.execution.rows_processed, 7);
        assert_eq!(report.execution.ragged_row_count, Some(1));
    }

    #[test]
    fn test_arrow_profiler_counts_every_padded_row_across_batches() {
        // One padded row per batch, so a count taken from any single batch, or
        // reset between them, lands short of seven.
        let mut temp_file = NamedTempFile::new().expect("temp file should be created");
        writeln!(temp_file, "name,age,city").expect("header should write");
        for row in 0..7 {
            writeln!(temp_file, "Name{row},{row}").expect("ragged row should write");
        }
        temp_file.flush().expect("temp file should flush");

        let report = ArrowProfiler::new()
            .batch_size(1)
            .csv_config(CsvParserConfig::default())
            .analyze_csv_file(temp_file.path())
            .expect("flexible parsing should pad every ragged row");

        assert_eq!(report.execution.rows_processed, 7);
        assert_eq!(report.execution.ragged_row_count, Some(7));
    }

    #[test]
    fn test_arrow_profiler_strict_rejects_a_short_row_with_field_counts() {
        // The wide-row case is covered below. A short row reaches Arrow first
        // now that the pre-scan no longer runs ahead of it, so the diagnostic
        // has to come back from the fallback pass rather than from Arrow.
        let mut temp_file = NamedTempFile::new().expect("temp file should be created");
        writeln!(temp_file, "name,age,city").expect("header should write");
        writeln!(temp_file, "Alice,25,Rome").expect("row should write");
        writeln!(temp_file, "Bob,30").expect("short row should write");
        temp_file.flush().expect("temp file should flush");

        let config = CsvParserConfig {
            flexible: false,
            ..CsvParserConfig::default()
        };
        let error = ArrowProfiler::new()
            .csv_config(config)
            .analyze_csv_file(temp_file.path())
            .expect_err("strict parsing must reject a short row");

        match error {
            DataProfilerError::CsvParsingError { message, .. } => {
                // Name both counts, the way the `csv` crate does and Arrow does
                // not, so passing Arrow's "expected 3 got 2" through unmapped
                // would fail here.
                assert!(
                    message.contains("found record with 2 fields")
                        && message.contains("has 3 fields"),
                    "{message}"
                );
                assert!(!is_field_count_error_message(&message), "{message}");
            }
            other => panic!("expected CsvParsingError, got {other:?}"),
        }
    }

    #[test]
    fn test_arrow_profiler_strict_rejects_ragged_rows_with_field_counts() {
        // Strict parsing still rejects, but the pre-scan gets there first, so
        // the diagnostic names the field counts the way every other path does
        // instead of Arrow's opaque "incorrect number of fields".
        let mut temp_file = NamedTempFile::new().expect("temp file should be created");
        writeln!(temp_file, "name,age,city").expect("header should write");
        writeln!(temp_file, "Alice,25,Rome").expect("row should write");
        writeln!(temp_file, "Bob,30,Milan,unexpected").expect("ragged row should write");
        temp_file.flush().expect("temp file should flush");

        let config = CsvParserConfig {
            flexible: false,
            ..CsvParserConfig::default()
        };
        let error = ArrowProfiler::new()
            .csv_config(config)
            .analyze_csv_file(temp_file.path())
            .expect_err("strict parsing must reject a ragged row");

        match error {
            DataProfilerError::CsvParsingError { message, .. } => {
                assert!(
                    message.contains("found record with 4 fields")
                        && message.contains("has 3 fields"),
                    "{message}"
                );
                assert!(!is_field_count_error_message(&message), "{message}");
            }
            other => panic!("expected CsvParsingError, got {other:?}"),
        }
    }

    #[test]
    fn csv_encoding_reports_raw_byte_for_capped_strict_arrow() -> Result<(), DataProfilerError> {
        for (encoding, high_byte) in [
            (CsvEncoding::Latin1, b'\xe9'),
            (CsvEncoding::Windows1252, b'\x80'),
        ] {
            for padding in [0, 8192] {
                let mut file = NamedTempFile::new()?;
                file.write_all(&[b'c', b'\n', high_byte])?;
                file.write_all(&vec![b'a'; padding])?;
                file.write_all(b"\na,b\n")?;
                file.flush()?;

                let error = ArrowProfiler::new()
                    .csv_config(CsvParserConfig::strict().max_rows(Some(2)))
                    .csv_encoding(Some(encoding))
                    .analyze_csv_file(file.path())
                    .expect_err("the ragged row is within the cap");
                let DataProfilerError::CsvParsingError { message, .. } = error else {
                    panic!("expected CsvParsingError, got {error:?}");
                };
                let raw_byte = 4 + padding;
                assert!(
                    message.contains(&format!("byte: {raw_byte})")),
                    "{encoding:?}: {message}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn csv_encoding_keeps_the_parse_error_if_the_offset_cannot_be_read()
    -> Result<(), DataProfilerError> {
        let mut reader = csv::Reader::from_reader("c\né\na,b\n".as_bytes());
        let parse_error = reader.byte_records().nth(1).unwrap().unwrap_err();
        let expected = parse_error.to_string();

        let directory = tempfile::tempdir()?;
        let write_only = File::create(directory.path().join("unreadable.csv"))?;
        let error = ArrowProfiler::new()
            .csv_encoding(Some(CsvEncoding::Latin1))
            .pre_scan_error(&write_only, parse_error);

        let DataProfilerError::CsvParsingError {
            message,
            source: Some(source),
            ..
        } = error
        else {
            panic!("expected the original CSV parse error, got {error:?}");
        };
        assert_eq!(message, expected);
        assert!(source.downcast_ref::<csv::Error>().is_some());
        Ok(())
    }

    #[test]
    fn test_typed_array_is_rejected_without_changing_column_state() -> Result<(), DataProfilerError>
    {
        let mut analyzer = ColumnAnalyzer::with_exact_limit_and_timeliness(
            None,
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None).0,
            true,
            true,
        );
        let typed = arrow::array::Float64Array::from(vec![Some(42.0), None, Some(f64::NAN)]);
        let error = analyzer
            .process_array(&typed)
            .expect_err("the CSV analyzer must reject typed input");
        assert!(
            error
                .to_string()
                .contains("Arrow CSV profiler expected a Utf8 array, got Float64"),
            "{error}"
        );

        // Rejection must happen before any counters or accumulators change.
        analyzer.process_array(&StringArray::from(vec!["1", "2"]))?;
        let profile = analyzer.to_column_profile(
            "value".to_string(),
            false,
            false,
            None,
            &SemanticHints::default(),
        );
        assert_eq!(profile.total_count, 2);
        assert_eq!(profile.null_count, 0);
        assert_eq!(profile.unique_count, Some(2));
        let ColumnStats::Numeric(stats) = profile.stats else {
            panic!("expected numeric statistics from the subsequent UTF-8 input");
        };
        assert_eq!(stats.min, 1.0);
        assert_eq!(stats.max, 2.0);
        assert_eq!(stats.mean, 1.5);
        Ok(())
    }

    #[test]
    fn test_boolean_and_all_null_csv_columns() -> Result<(), DataProfilerError> {
        let mut csv = NamedTempFile::new()?;
        writeln!(csv, "flag,all_null")?;
        for flag in ["true", "false", "TRUE", "", "True", "False"] {
            writeln!(csv, "{flag},")?;
        }
        csv.flush()?;

        let report = ArrowProfiler::new()
            .batch_size(2)
            .analyze_csv_file(csv.path())?;
        let flag = &report.column_profiles[0];
        assert_eq!(flag.data_type, DataType::Boolean);
        assert_eq!(flag.total_count, 6);
        assert_eq!(flag.null_count, 1);
        match &flag.stats {
            ColumnStats::Boolean(stats) => {
                assert_eq!(stats.true_count, 3);
                assert_eq!(stats.false_count, 2);
                assert!((stats.true_ratio - 0.6).abs() < 0.001);
            }
            other => panic!("expected Boolean stats, got {other:?}"),
        }

        let all_null = &report.column_profiles[1];
        assert_eq!(all_null.total_count, 6);
        assert_eq!(all_null.null_count, 6);
        assert_eq!(all_null.unique_count, Some(0));
        Ok(())
    }

    /// The width a repair decodes at is found over what a byte-limited decode
    /// can reach (#1567): to the first batch boundary at or past the limit.
    #[test]
    fn csv_encoding_byte_limited_repair_uses_source_bytes() -> Result<(), DataProfilerError> {
        let batch_size = 1_500;
        let mut bytes = b"a,b\n".to_vec();
        for _ in 0..batch_size {
            bytes.extend_from_slice(b"\x80,b\n");
        }
        bytes.extend_from_slice(b"x,y,z\n");
        for _ in 0..9_000 {
            bytes.extend_from_slice(b"\x80,b\n");
        }
        let mut file = NamedTempFile::new()?;
        file.write_all(&bytes)?;
        file.flush()?;

        let report = ArrowProfiler::new()
            .csv_config(CsvParserConfig::default())
            .csv_encoding(Some(CsvEncoding::Windows1252))
            .batch_size(batch_size)
            .stop_condition(StopCondition::MaxBytes(9_000))
            .analyze_csv_file(file.path())?;

        assert_eq!(report.execution.rows_processed, 3_000);
        assert_eq!(report.execution.ragged_row_count, Some(1));
        assert_eq!(report.column_profiles.len(), 2);
        Ok(())
    }

    /// A reader that counts the bytes it hands out.
    struct Counted<R> {
        inner: R,
        read: std::rc::Rc<std::cell::Cell<usize>>,
    }

    impl<R: Read> Read for Counted<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = self.inner.read(buf)?;
            self.read.set(self.read.get() + n);
            Ok(n)
        }
    }

    #[test]
    fn the_short_row_tracker_reads_no_further_than_the_rows_it_is_asked_for() {
        let mut text = String::from("a,b,c\n");
        for i in 0..200_000 {
            text.push_str(&format!("{i}\n"));
        }
        let read = std::rc::Rc::new(std::cell::Cell::new(0));
        let source = Counted {
            inner: std::io::Cursor::new(text.clone().into_bytes()),
            read: read.clone(),
        };
        let builder = {
            let mut builder = csv::ReaderBuilder::new();
            builder.flexible(true);
            builder
        };
        let mut tracker = ShortRowTracker::new(&builder, source).unwrap();

        let first = tracker.until(1_000).unwrap();
        assert_eq!(first.len(), 1_000);
        assert_eq!(first[0], (0, 1));
        assert_eq!(first[999].0, 999);
        // The reader's own buffer reads ahead a few KiB, not the file.
        assert!(
            read.get() < 32 * 1024,
            "read {} of {} bytes for 1000 rows",
            read.get(),
            text.len()
        );
        let second = tracker.until(1_500).unwrap();
        assert_eq!(second.len(), 500);
        assert_eq!(second[0].0, 1_000);
    }

    #[test]
    fn a_byte_limited_run_with_a_blank_vocabulary_reads_no_further_than_the_decode()
    -> Result<(), DataProfilerError> {
        let mut text = String::from("a,b,c\n");
        for i in 0..400_000 {
            text.push_str(&format!("{i}\n"));
        }
        let mut file = NamedTempFile::new()?;
        file.write_all(text.as_bytes())?;
        file.flush()?;

        let report = ArrowProfiler::new()
            .csv_config(CsvParserConfig::default())
            .null_values(dataprof_core::NullValues::replace([] as [&str; 0]))
            .stop_condition(StopCondition::MaxBytes(100_000))
            .analyze_csv_file(file.path())?;

        let consumed = report.execution.bytes_consumed.expect("bytes consumed");
        assert!(consumed < text.len() as u64 / 4, "read {consumed} bytes");
        // Every short row of the rows read has its padded fields null.
        let rows = report.execution.rows_processed;
        assert!(rows > 0 && rows < 400_000);
        for column in &report.column_profiles[1..] {
            assert_eq!(column.null_count, rows, "{}", column.name);
        }
        Ok(())
    }

    #[test]
    fn a_repair_scan_under_a_byte_limit_stops_at_the_batch_that_crosses_it() {
        let mut text = String::from("a,b\n1,2,3\n");
        for i in 0..40 {
            text.push_str(&format!("{i},{i}\n"));
        }
        text.push_str("1,2,3,4,5\n");
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(text.as_bytes()).unwrap();
        file.flush().unwrap();
        let profiler = ArrowProfiler::new()
            .batch_size(10)
            .csv_config(CsvParserConfig::default());
        let handle = File::open(file.path()).unwrap();

        let whole = profiler.pre_scan(&handle, None, None).unwrap();
        assert_eq!(whole.max_fields, 5);
        let bounded = profiler.pre_scan(&handle, None, Some(10)).unwrap();
        assert_eq!(bounded.max_fields, 3);
        assert_eq!(bounded.ragged_row_count, 1);
    }

    #[test]
    fn analyze_csv_opened_file_reads_only_the_opened_handle() -> Result<(), DataProfilerError> {
        use std::io::SeekFrom;

        struct Case<'a> {
            name: &'a str,
            file_a: &'a [u8],
            file_b: &'a [u8],
            config: CsvParserConfig,
            seek_a_to_end: bool,
            expected_columns: &'a [&'a str],
            expected_mean: Option<(&'a str, f64)>,
            expected_rows: usize,
            expected_ragged: Option<usize>,
            expected_truncation: Option<TruncationReason>,
            expected_unterminated_quote: Option<bool>,
        }

        let cases = [
            Case {
                name: "plain",
                file_a: b"a_id,a_score\n1,10\n2,20\n3,30\n",
                file_b: b"b_x,b_y,b_z\n100,200,300\n400,500,600\n700,800,900\n1000,1100,1200\n",
                config: CsvParserConfig::default(),
                seek_a_to_end: true,
                expected_columns: &["a_id", "a_score"],
                expected_mean: Some(("a_score", 20.0)),
                expected_rows: 3,
                expected_ragged: Some(0),
                expected_truncation: None,
                expected_unterminated_quote: Some(false),
            },
            Case {
                name: "retry_wide_record",
                file_a: b"a_key,a_val\n1,10,extra1,extra2\n2,30\n",
                file_b: b"b_col1,b_col2\n999,888\n777,666\n555,444\n",
                config: CsvParserConfig::default(),
                seek_a_to_end: false,
                expected_columns: &["a_key", "a_val"],
                expected_mean: Some(("a_val", 20.0)),
                expected_rows: 2,
                expected_ragged: Some(1),
                expected_truncation: None,
                expected_unterminated_quote: Some(false),
            },
            Case {
                name: "row_cap_prescan",
                file_a: b"a_name,a_amt\nfirst,40\nsecond,60,surplus\nthird,80\n",
                file_b: b"b_only,b_num\nonly,999\n",
                config: CsvParserConfig::default().max_rows(Some(2)),
                seek_a_to_end: false,
                expected_columns: &["a_name", "a_amt"],
                expected_mean: Some(("a_amt", 50.0)),
                expected_rows: 2,
                expected_ragged: Some(1),
                expected_truncation: Some(TruncationReason::MaxRows(2)),
                expected_unterminated_quote: None,
            },
            Case {
                name: "header_only",
                file_a: b"a_h1,a_h2\n",
                file_b: b"b_h1,b_h2,b_h3\n1,2,3\n4,5,6\n",
                config: CsvParserConfig::default(),
                seek_a_to_end: false,
                expected_columns: &["a_h1", "a_h2"],
                expected_mean: None,
                expected_rows: 0,
                expected_ragged: Some(0),
                expected_truncation: None,
                expected_unterminated_quote: Some(false),
            },
            Case {
                name: "blank_lines_only",
                file_a: b"\n\n\n",
                file_b: b"\"unclosed_in_b\n",
                config: CsvParserConfig::default(),
                seek_a_to_end: false,
                expected_columns: &[],
                expected_mean: None,
                expected_rows: 0,
                expected_ragged: Some(0),
                expected_truncation: None,
                expected_unterminated_quote: Some(false),
            },
        ];

        let mut wrong = Vec::new();
        for case in cases {
            assert_ne!(
                case.file_a.len(),
                case.file_b.len(),
                "{}: fixtures must have distinct sizes so size_bytes discriminates A from B",
                case.name
            );

            let mut file_a = NamedTempFile::new()?;
            file_a.write_all(case.file_a)?;
            file_a.flush()?;

            let mut file_b = NamedTempFile::new()?;
            file_b.write_all(case.file_b)?;
            file_b.flush()?;

            let mut opened_a = File::open(file_a.path())?;
            if case.seek_a_to_end {
                opened_a.seek(SeekFrom::End(0))?;
            }

            let report = match ArrowProfiler::new()
                .csv_config(case.config)
                .analyze_csv_opened_file(opened_a, file_b.path())
            {
                Ok(report) => report,
                Err(error) => {
                    wrong.push(format!("{}: analyze failed: {error}", case.name));
                    continue;
                }
            };

            let columns: Vec<&str> = report
                .column_profiles
                .iter()
                .map(|c| c.name.as_str())
                .collect();
            if columns != case.expected_columns {
                wrong.push(format!(
                    "{}: columns got {:?}, want {:?}",
                    case.name, columns, case.expected_columns
                ));
            }

            if let Some((col_name, want_mean)) = case.expected_mean {
                match report.column_profiles.iter().find(|c| c.name == col_name) {
                    Some(col) => match &col.stats {
                        ColumnStats::Numeric(stats) => {
                            if (stats.mean - want_mean).abs() > 1e-9 {
                                wrong.push(format!(
                                    "{}: {col_name}.mean got {}, want {want_mean}",
                                    case.name, stats.mean
                                ));
                            }
                        }
                        other => wrong.push(format!(
                            "{}: {col_name}.stats expected Numeric, got {other:?}",
                            case.name
                        )),
                    },
                    None => wrong.push(format!("{}: missing column {col_name}", case.name)),
                }
            }

            if report.execution.rows_processed != case.expected_rows {
                wrong.push(format!(
                    "{}: rows_processed got {}, want {}",
                    case.name, report.execution.rows_processed, case.expected_rows
                ));
            }
            if report.execution.ragged_row_count != case.expected_ragged {
                wrong.push(format!(
                    "{}: ragged_row_count got {:?}, want {:?}",
                    case.name, report.execution.ragged_row_count, case.expected_ragged
                ));
            }
            if report.execution.truncation_reason != case.expected_truncation {
                wrong.push(format!(
                    "{}: truncation_reason got {:?}, want {:?}",
                    case.name, report.execution.truncation_reason, case.expected_truncation
                ));
            }
            if report.execution.unterminated_quote != case.expected_unterminated_quote {
                wrong.push(format!(
                    "{}: unterminated_quote got {:?}, want {:?}",
                    case.name,
                    report.execution.unterminated_quote,
                    case.expected_unterminated_quote
                ));
            }

            match &report.data_source {
                DataSource::File {
                    path, size_bytes, ..
                } => {
                    let want_path = file_b.path().display().to_string();
                    if *path != want_path {
                        wrong.push(format!(
                            "{}: data_source.path got {path:?}, want {want_path:?}",
                            case.name
                        ));
                    }
                    let want_size = case.file_a.len() as u64;
                    if *size_bytes != want_size {
                        wrong.push(format!(
                            "{}: size_bytes got {size_bytes}, want {want_size}",
                            case.name
                        ));
                    }
                }
                other => wrong.push(format!(
                    "{}: expected DataSource::File, got {other:?}",
                    case.name
                )),
            }
        }

        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }
}
