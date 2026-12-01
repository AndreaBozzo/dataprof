//! Schema inference, row counts, and structural summaries.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof) to
//! profile a file or run a partial analysis. The facade re-exports
//! [`infer_schema`], [`quick_row_count`], and [`analyze_structure`]
//! without a feature flag. Its `parquet` feature adds Parquet inputs,
//! and `async-streaming` re-exports async schema and row-count functions.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

use std::fs;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::time::Instant;

#[cfg(feature = "parquet")]
use parquet::arrow::ProjectionMask;
#[cfg(feature = "parquet")]
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Deserialize;

#[cfg(feature = "parquet")]
use dataprof_core::DataType;
use dataprof_core::{
    ColumnProfile, ColumnSchema, CountMethod, DataProfilerError, FileFormat, RowCountEstimate,
    SchemaResult, StructureColumnSummary, StructureReport,
};
use dataprof_csv::CsvParserConfig;
use dataprof_json::JsonParserConfig;
#[cfg(feature = "parquet")]
use dataprof_parquet::{
    RecordBatchAnalyzer, data_type_from_arrow_type, logical_arrow_type, sampling_can_decide_type,
};
use dataprof_runtime::StreamingColumnCollection;

/// Schema inference sample size (rows to read for CSV/JSON).
const SCHEMA_SAMPLE_ROWS: usize = 1000;

/// JSONL file size threshold for full-scan vs sampling row count (10 MB).
const FULL_SCAN_THRESHOLD: u64 = 10 * 1024 * 1024;

/// Number of lines to sample for JSONL row estimation.
const ROW_SAMPLE_LINES: usize = 10_000;

/// Number of evenly-spaced windows sampled across a large file when estimating
/// a JSONL row count. Sampling at multiple offsets removes the prefix bias of the
/// old first-N-lines approach.
const ROW_SAMPLE_WINDOWS: usize = 16;

/// Lines measured per sampling window. Keeps the total sampled-line budget in
/// line with [`ROW_SAMPLE_LINES`].
const ROW_SAMPLE_LINES_PER_WINDOW: usize = ROW_SAMPLE_LINES / ROW_SAMPLE_WINDOWS;

/// Default row cap for `analyze_structure()`.
const STRUCTURE_SAMPLE_ROWS: usize = 1000;

/// Batch size for the Parquet value sample. Caps the decode buffer when a
/// caller asks `analyze_structure()` for a row limit far above the sample
/// budget; the reader is stopped by its row limit, not by this.
#[cfg(feature = "parquet")]
const PARQUET_SAMPLE_BATCH_ROWS: usize = 8192;

fn map_io_error(path: &Path, error: std::io::Error) -> DataProfilerError {
    if error.kind() == std::io::ErrorKind::NotFound {
        DataProfilerError::FileNotFound {
            path: path.display().to_string(),
        }
    } else {
        DataProfilerError::io_error(error)
    }
}

// ---------------------------------------------------------------------------
// Public free functions
// ---------------------------------------------------------------------------

/// Infer the schema (column names + data types) of a file.
///
/// This is much faster than a full `Profiler::analyze_file` because it reads
/// only a small sample of rows. A Parquet file is answered from its
/// metadata wherever the metadata decides the type; its text columns are
/// sampled, because only their values say whether they hold dates,
/// integers or text (#693).
///
/// # Example
/// ```no_run
/// let schema = dataprof_partial::infer_schema("data.csv").unwrap();
/// for col in &schema.columns {
///     println!("{}: {:?}", col.name, col.data_type);
/// }
/// ```
pub fn infer_schema<P: AsRef<Path>>(path: P) -> Result<SchemaResult, DataProfilerError> {
    let path = path.as_ref();
    let format = detect_format(path);
    // The extension chose the format. That is not a selection, so the Parquet
    // hint keeps the Rust and Python spellings (#1356).
    infer_schema_from_format(path, &format, None)
}

/// Quick row count (exact or estimated) for a file.
///
/// Returns an exact count for CSV, JSON arrays and Parquet; an estimate for
/// large JSONL files via sampling. CSV counting scans logical records.
///
/// # Example
/// ```no_run
/// let est = dataprof_partial::quick_row_count("data.csv").unwrap();
/// println!("{} rows (exact={})", est.count, est.exact);
/// ```
pub fn quick_row_count<P: AsRef<Path>>(path: P) -> Result<RowCountEstimate, DataProfilerError> {
    let path = path.as_ref();
    let format = detect_format(path);
    // The extension chose the format. That is not a selection, so the Parquet
    // hint keeps the Rust and Python spellings (#1356).
    quick_row_count_from_format(path, &format, None)
}

/// Analyze a file's structure with a bounded, lightweight pass.
///
/// This composes the existing partial-analysis primitives and parser-level
/// streaming counters. It does not compute quality scores, pattern detection,
/// recommendations, or raw sample values.
pub fn analyze_structure<P: AsRef<Path>>(
    path: P,
    max_rows: Option<usize>,
) -> Result<StructureReport, DataProfilerError> {
    let path = path.as_ref();
    let format = detect_format(path);
    // The extension chose the format. That is not a selection, so the Parquet
    // hint keeps the Rust and Python spellings (#1356).
    analyze_structure_from_format(path, &format, None, max_rows)
}

/// Detect file format from extension.
pub fn detect_format(file_path: &Path) -> FileFormat {
    file_path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| match ext.to_ascii_lowercase().as_str() {
            "csv" | "tsv" | "txt" => FileFormat::Csv,
            "json" => FileFormat::Json,
            "jsonl" | "ndjson" => FileFormat::Jsonl,
            "parquet" => FileFormat::Parquet,
            other => FileFormat::Unknown(other.to_string()),
        })
        .unwrap_or(FileFormat::Csv)
}

// ---------------------------------------------------------------------------
// Format-aware internals (also used by Profiler methods)
// ---------------------------------------------------------------------------

/// Refuse a binary file (gzip, zstd, zip, Parquet, Arrow IPC, Feather V1) on
/// every route that would read it as text, including an unknown extension, so
/// it fails with what the file is rather than a parse error or an unsupported
/// extension (#893).
fn reject_binary_text_input(
    path: &Path,
    format: &FileFormat,
    explicit: Option<&FileFormat>,
) -> Result<(), DataProfilerError> {
    if matches!(format, FileFormat::Parquet) {
        return Ok(());
    }
    // `explicit` is the format the caller selected. Comparing it with the
    // extension would drop a selection that repeats the extension, and a
    // Parquet file named `.csv` read as CSV would keep the Rust and Python
    // spellings. An inferred call passes `None` (#1356).
    dataprof_core::binary_input::reject_binary_input_with_format(path, explicit)
}

/// [`infer_schema`] for a caller who selected `format`.
///
/// The selection is named in the Parquet hint even when it is the format the
/// extension already has.
pub fn infer_schema_with_format(
    path: &Path,
    format: FileFormat,
) -> Result<SchemaResult, DataProfilerError> {
    infer_schema_from_format(path, &format, Some(&format))
}

fn infer_schema_from_format(
    path: &Path,
    format: &FileFormat,
    explicit: Option<&FileFormat>,
) -> Result<SchemaResult, DataProfilerError> {
    let start = Instant::now();
    DataProfilerError::reject_directory(path, fs::metadata(path).ok().as_ref())?;
    reject_binary_text_input(path, format, explicit)?;

    match format {
        FileFormat::Parquet => {
            #[cfg(feature = "parquet")]
            {
                infer_schema_parquet(path, start, SCHEMA_SAMPLE_ROWS)
            }
            #[cfg(not(feature = "parquet"))]
            {
                Err(DataProfilerError::UnsupportedFormat {
                    format: "parquet (enable the `parquet` feature)".to_string(),
                })
            }
        }
        FileFormat::Csv => infer_schema_csv(path, start),
        FileFormat::Json | FileFormat::Jsonl => infer_schema_json(path, format, start),
        // `Arrow` and any later variant have no reader on these paths.
        _ => Err(DataProfilerError::UnsupportedFormat {
            format: format.to_string(),
        }),
    }
}

/// [`quick_row_count`] for a caller who selected `format`.
///
/// The selection is named in the Parquet hint even when it is the format the
/// extension already has.
pub fn quick_row_count_with_format(
    path: &Path,
    format: FileFormat,
) -> Result<RowCountEstimate, DataProfilerError> {
    quick_row_count_from_format(path, &format, Some(&format))
}

fn quick_row_count_from_format(
    path: &Path,
    format: &FileFormat,
    explicit: Option<&FileFormat>,
) -> Result<RowCountEstimate, DataProfilerError> {
    let start = Instant::now();
    DataProfilerError::reject_directory(path, fs::metadata(path).ok().as_ref())?;
    reject_binary_text_input(path, format, explicit)?;

    match format {
        FileFormat::Parquet => {
            #[cfg(feature = "parquet")]
            {
                count_parquet(path, start)
            }
            #[cfg(not(feature = "parquet"))]
            {
                Err(DataProfilerError::UnsupportedFormat {
                    format: "parquet (enable the `parquet` feature)".to_string(),
                })
            }
        }
        FileFormat::Csv => count_csv(path, start),
        FileFormat::Json | FileFormat::Jsonl => count_json(path, format.clone(), start),
        // `Arrow` and any later variant have no reader on these paths.
        _ => Err(DataProfilerError::UnsupportedFormat {
            format: format.to_string(),
        }),
    }
}

/// [`analyze_structure`] for a caller who selected `format`.
///
/// The selection is named in the Parquet hint even when it is the format the
/// extension already has.
pub fn analyze_structure_with_format(
    path: &Path,
    format: FileFormat,
    max_rows: Option<usize>,
) -> Result<StructureReport, DataProfilerError> {
    analyze_structure_from_format(path, &format, Some(&format), max_rows)
}

fn analyze_structure_from_format(
    path: &Path,
    format: &FileFormat,
    explicit: Option<&FileFormat>,
    max_rows: Option<usize>,
) -> Result<StructureReport, DataProfilerError> {
    // Establish file existence up front so all formats return the same
    // path-specific error shape as the existing partial APIs.
    let metadata = fs::metadata(path).map_err(|error| map_io_error(path, error))?;
    DataProfilerError::reject_directory(path, Some(&metadata))?;

    let limit = max_rows.unwrap_or(STRUCTURE_SAMPLE_ROWS);
    reject_binary_text_input(path, format, explicit)?;

    match format {
        FileFormat::Csv => analyze_structure_csv(path, limit),
        FileFormat::Json | FileFormat::Jsonl => analyze_structure_json(path, format.clone(), limit),
        FileFormat::Parquet => analyze_structure_parquet(path, limit),
        // `Arrow` and any later variant have no reader on these paths.
        _ => Err(DataProfilerError::UnsupportedFormat {
            format: format.to_string(),
        }),
    }
}

// ---------------------------------------------------------------------------
// Schema inference — per format
// ---------------------------------------------------------------------------

/// Infer a Parquet schema, reading values only for the columns whose type the
/// file's metadata cannot decide.
///
/// A Parquet writer that did not type its input leaves dates, integers and
/// booleans in `Utf8` columns — the shape any CSV-to-Parquet export produces.
/// `profile()` re-infers those from the values, so a metadata-only schema
/// disagreed with the full profiler about the same column of the same file, and
/// with `infer_schema()` on the identical data as CSV (#693).
///
/// The metadata fast path is kept where it is authoritative: a column whose
/// Arrow type decides its profiled type costs no read, so a fully typed file
/// still reports `rows_sampled: 0`. Only text columns are projected, and only
/// up to `sample_rows` of them, so the cost is bounded by the sample rather
/// than the file.
///
/// The sample is the file prefix, as the profiling row cap is; spreading it
/// across row groups is #639.
#[cfg(feature = "parquet")]
fn infer_schema_parquet(
    path: &Path,
    start: Instant,
    sample_rows: usize,
) -> Result<SchemaResult, DataProfilerError> {
    parquet_scan(path, start, sample_rows, false).map(|scan| scan.schema)
}

/// What one bounded pass over a Parquet file's metadata (and, where it must,
/// its values) can say about the file.
#[cfg(feature = "parquet")]
struct ParquetScan {
    schema: SchemaResult,
    /// Names of the columns whose type the metadata could not decide.
    value_typed: Vec<String>,
    /// Exact whole-file null counts, by column name. A column is absent when
    /// no count could be established for the whole file — never a partial one.
    null_counts: std::collections::HashMap<String, usize>,
    /// Rows in the file, from the footer. Exact.
    total_rows: usize,
}

/// One pass for both partial surfaces.
///
/// `value_typed` is the schema decision, not a report of what the read
/// produced: a text column is governed by its values whether or not the
/// caller's row budget let them be read. `rows_sampled` and `truncated` say
/// what was read, and the CSV path draws the same line — it labels every column
/// `"sample"` at `max_rows(0)`.
///
/// `counters` asks for the per-column null counts `analyze_structure()`
/// reports and `infer_schema()` has no use for. They come from the footer,
/// which carries an exact per-column-chunk null count for the whole file at no
/// read cost — except for floats, where the footer counts absent values and the
/// profiler also counts NaN, so the footer number is a lower bound rather than
/// an answer (#700). Those columns are counted from the values instead, and
/// only when the scan covered the file: every counter in the report describes
/// the whole file, or is absent.
#[cfg(feature = "parquet")]
fn parquet_scan(
    path: &Path,
    start: Instant,
    sample_rows: usize,
    counters: bool,
) -> Result<ParquetScan, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;

    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
        DataProfilerError::parquet_with_source(format!("Failed to read Parquet metadata: {}", e), e)
    })?;

    let arrow_schema = builder.schema().clone();

    // Reject duplicate names up front, on the *whole* schema.
    //
    // Two reasons, and either alone is enough. The full profiler refuses this
    // file, and so does `infer_schema()` on a CSV with a duplicated header, so
    // answering here made Parquet the one surface that accepted a file nothing
    // else would read. And the sample below is projected: with `x: Int64` and
    // `x: Utf8` the projection hides the collision from the analyzer's own
    // validation, and the sampled type then lands on whichever `x` comes first
    // — reporting the integer column as a date and leaving the text column at
    // its fallback. Validating here also makes the name lookup after the scan
    // unambiguous by construction.
    let names: Vec<String> = arrow_schema
        .fields()
        .iter()
        .map(|field| field.name().to_string())
        .collect();
    dataprof_core::validate_unique_column_names(&names, "Arrow/Parquet schema")?;

    let mut columns: Vec<ColumnSchema> = Vec::with_capacity(arrow_schema.fields().len());
    let mut text_columns: Vec<usize> = Vec::new();
    // Columns whose null count the footer cannot answer, so they are counted
    // from the values with the text sample. Empty unless counters were asked
    // for.
    let mut nan_capable_columns: Vec<usize> = Vec::new();

    for (index, field) in arrow_schema.fields().iter().enumerate() {
        let logical = logical_arrow_type(field.data_type());
        if counters && counts_nan_as_null(&logical) {
            nan_capable_columns.push(index);
        }
        let data_type = match data_type_from_arrow_type(&logical) {
            // The Arrow type decides this column on its own, and the profiler
            // reads the same list.
            Some(decided) => decided,
            // No arm: the profiler types this column from its values. Where the
            // values *are* their rendering the sample below settles it; where
            // the rendering is an encoding the profiler reports `String`, which
            // is what stands here (binary is #645).
            None => {
                if sampling_can_decide_type(&logical) {
                    text_columns.push(index);
                }
                DataType::String
            }
        };

        columns.push(ColumnSchema {
            name: field.name().clone(),
            data_type,
        });
    }

    let total_rows = builder.metadata().file_metadata().num_rows().max(0) as usize;

    // The footer's counts, for the columns whose definition of null it shares.
    // Read before the builder is consumed by the projection below.
    let mut null_counts = if counters {
        footer_null_counts(&builder, &columns, &nan_capable_columns)
    } else {
        std::collections::HashMap::new()
    };

    // Which columns the scan has to open the data for. Text columns need it to
    // be typed at all, even from a prefix. NaN-capable columns need it only for
    // their null count, which is reported only when it covers the file — so
    // when the budget cannot cover the file, reading them would buy a number
    // that gets thrown away, and they are left out.
    let mut projected: Vec<usize> = text_columns.clone();
    if total_rows <= sample_rows {
        projected.extend(nan_capable_columns.iter().copied());
    }
    projected.sort_unstable();
    projected.dedup();

    if projected.is_empty() || sample_rows == 0 {
        let value_typed = value_typed_names(&columns, &text_columns);
        return Ok(ParquetScan {
            schema: SchemaResult {
                columns,
                rows_sampled: 0,
                inference_time_ms: start.elapsed().as_millis(),
                // Stable only because nothing was left to read: either the
                // metadata typed every column, or the file has no rows. A
                // caller who asked for a zero-row sample of a file that does
                // have text columns is told the schema is not settled, as the
                // CSV and JSON paths tell them.
                schema_stable: text_columns.is_empty() || total_rows == 0,
            },
            value_typed,
            null_counts,
            total_rows,
        });
    }

    let projection = ProjectionMask::roots(builder.parquet_schema(), projected.iter().copied());
    // `RecordBatchReader::schema()` needs the trait in scope; the projected
    // schema is what the analyzer must be seeded with, not the file's.
    use arrow::record_batch::RecordBatchReader as _;
    let reader = builder
        .with_projection(projection)
        .with_batch_size(sample_rows.min(PARQUET_SAMPLE_BATCH_ROWS))
        .with_limit(sample_rows)
        .build()
        .map_err(|e| {
            DataProfilerError::parquet_with_source(
                format!("Failed to read Parquet sample: {}", e),
                e,
            )
        })?;

    // The profiler's own analyzer, so the type comes off a `ColumnProfile`
    // exactly as it does for CSV and JSON in `schema_from_profiles`. Statistics
    // and patterns are skipped: only the type is read.
    let mut analyzer = RecordBatchAnalyzer::new();
    // Seed from the projected schema: a zero-row file yields no batch, and
    // without this its columns would have no profile to read a type or a count
    // off — the same reason the Parquet profiler seeds itself.
    analyzer
        .initialize_schema(reader.schema().as_ref())
        .map_err(|e| {
            DataProfilerError::parquet_error(&format!("Failed to read Parquet schema: {}", e))
        })?;
    let mut rows_sampled = 0usize;
    for batch in reader {
        let batch = batch.map_err(|e| {
            DataProfilerError::parquet_with_source(
                format!("Failed to read Parquet sample: {}", e),
                e,
            )
        })?;
        rows_sampled += batch.num_rows();
        analyzer.process_batch(&batch).map_err(|e| {
            DataProfilerError::parquet_error(&format!("Failed to analyze Parquet sample: {}", e))
        })?;
    }

    // A count from a truncated scan describes a prefix, and its neighbours in
    // the report describe the whole file. Rather than mix the two scopes in one
    // row, a column the scan could not cover keeps no count at all.
    let scan_covered_file = rows_sampled >= total_rows;
    let text_names = value_typed_names(&columns, &text_columns);

    // Names are unique — validated above — so this lookup names one column.
    for profile in analyzer.to_profiles(true, true, None) {
        let types_from_values = text_names.contains(&profile.name);
        if counters && scan_covered_file {
            null_counts.insert(profile.name.clone(), profile.null_count);
        }
        if !types_from_values {
            continue;
        }
        if let Some(column) = columns
            .iter_mut()
            .find(|column| column.name == profile.name)
        {
            column.data_type = profile.data_type;
        }
    }

    Ok(ParquetScan {
        schema: SchemaResult {
            columns,
            rows_sampled,
            inference_time_ms: start.elapsed().as_millis(),
            // Every row of the sampled columns was read, so no further row can
            // change a type. A truncated sample can: the same clause the CSV
            // and JSON paths report.
            schema_stable: scan_covered_file,
        },
        value_typed: text_names,
        null_counts,
        total_rows,
    })
}

/// Whether the profiler counts values in this column as null that the Parquet
/// footer does not.
///
/// The footer counts absent values — definition levels. The profiler counts NaN
/// as null too, so for a float column holding `[1.0, NaN, null, 4.0]` the
/// footer says 1 and a full profile says 2. Taking the footer number there
/// would put a different number in the fast path than in the profile, which is
/// the defect #693 fixed for types; these columns are counted from their values
/// instead (#700).
///
/// Only floats: no other type has a NaN. Decimals are exact.
#[cfg(feature = "parquet")]
fn counts_nan_as_null(logical: &arrow::datatypes::DataType) -> bool {
    matches!(
        logical,
        arrow::datatypes::DataType::Float16
            | arrow::datatypes::DataType::Float32
            | arrow::datatypes::DataType::Float64
    )
}

/// Exact whole-file null counts from the footer's column-chunk statistics.
///
/// Free: the footer is already read for the schema and the row count. A column
/// is left out — rather than guessed at — when any row group omits the
/// statistic, when the column is nested (its leaves have multi-part paths and
/// their null counts describe levels, not the column), or when the profiler
/// would count values the footer does not (`counts_nan_as_null`).
#[cfg(feature = "parquet")]
fn footer_null_counts(
    builder: &ParquetRecordBatchReaderBuilder<fs::File>,
    columns: &[ColumnSchema],
    counted_from_values: &[usize],
) -> std::collections::HashMap<String, usize> {
    let metadata = builder.metadata();
    let descriptor = builder.parquet_schema();

    // Top-level primitives only: a nested column's leaves carry multi-part
    // paths, so they never match a field name and the column is left out.
    let mut leaf_of_column: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    for leaf in 0..descriptor.num_columns() {
        let path = descriptor.column(leaf).path().parts().to_vec();
        if let [only] = path.as_slice() {
            leaf_of_column.insert(only.clone(), leaf);
        }
    }

    let mut counts = std::collections::HashMap::new();
    for (index, column) in columns.iter().enumerate() {
        if counted_from_values.contains(&index) {
            continue;
        }
        let Some(leaf) = leaf_of_column.get(column.name.as_str()).copied() else {
            continue;
        };

        let mut total = 0usize;
        let mut every_group_reported = true;
        for group in 0..metadata.num_row_groups() {
            match metadata
                .row_group(group)
                .column(leaf)
                .statistics()
                .and_then(|statistics| statistics.null_count_opt())
            {
                Some(nulls) => total += nulls as usize,
                None => {
                    every_group_reported = false;
                    break;
                }
            }
        }

        if every_group_reported {
            counts.insert(column.name.clone(), total);
        }
    }

    counts
}

/// The names of the columns whose type the metadata could not decide.
#[cfg(feature = "parquet")]
fn value_typed_names(columns: &[ColumnSchema], text_columns: &[usize]) -> Vec<String> {
    text_columns
        .iter()
        .map(|index| columns[*index].name.clone())
        .collect()
}

fn infer_schema_csv(path: &Path, start: Instant) -> Result<SchemaResult, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;
    let mut result = infer_schema_from_csv_reader(file, true)?;
    result.inference_time_ms = start.elapsed().as_millis();
    Ok(result)
}

fn infer_schema_json(
    path: &Path,
    format: &FileFormat,
    start: Instant,
) -> Result<SchemaResult, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;
    let mut result = infer_schema_from_json_reader(BufReader::new(file), format)?;
    result.inference_time_ms = start.elapsed().as_millis();
    Ok(result)
}

// ---------------------------------------------------------------------------
// Reader-based helpers (shared by sync file and async stream paths)
// ---------------------------------------------------------------------------

/// Infer schema from any CSV reader. Reads up to `SCHEMA_SAMPLE_ROWS` rows.
fn infer_schema_from_csv_reader<R: Read>(
    reader: R,
    has_header: bool,
) -> Result<SchemaResult, DataProfilerError> {
    // Probe one record past the cap: a source with exactly SCHEMA_SAMPLE_ROWS
    // records reads `cap` (not truncated), anything larger reads `cap + 1`
    // (truncated). rows_sampled is clamped back to the cap so the public
    // number never exceeds it.
    let config = CsvParserConfig::default()
        .has_header(has_header)
        .max_rows(Some(SCHEMA_SAMPLE_ROWS + 1));
    let (profiles, _column_stats, rows_read, _headers) =
        dataprof_csv::analyze_csv_from_reader(reader, &config)?;

    let rows_sampled = rows_read.min(SCHEMA_SAMPLE_ROWS);
    let truncated = rows_read > SCHEMA_SAMPLE_ROWS;

    // Zero elapsed: the caller patches the timing.
    Ok(schema_from_profiles(&profiles, rows_sampled, truncated, 0))
}

/// Infer schema from any JSON/JSONL reader. Reads up to `SCHEMA_SAMPLE_ROWS` rows.
fn infer_schema_from_json_reader<R: BufRead>(
    reader: R,
    format: &FileFormat,
) -> Result<SchemaResult, DataProfilerError> {
    // Same one-past-the-cap probe as the CSV path: the scan keeps going to
    // `cap + 1`, so `rows_read > cap` is the truncation signal while a source
    // with exactly `cap` records reports itself as fully consumed.
    let config = match format {
        FileFormat::Jsonl => JsonParserConfig::jsonl().with_max_rows(SCHEMA_SAMPLE_ROWS + 1),
        FileFormat::Json => JsonParserConfig::json_document().with_max_rows(SCHEMA_SAMPLE_ROWS + 1),
        _ => JsonParserConfig::default().with_max_rows(SCHEMA_SAMPLE_ROWS + 1),
    };
    let (profiles, _column_stats, rows_read, _malformed_lines, _detected_format) =
        dataprof_json::analyze_json_from_reader(reader, &config)?;

    let rows_sampled = rows_read.min(SCHEMA_SAMPLE_ROWS);
    let truncated = rows_read > SCHEMA_SAMPLE_ROWS;

    // Zero elapsed: the caller patches the timing.
    Ok(schema_from_profiles(&profiles, rows_sampled, truncated, 0))
}

/// Infer schema from a generic reader, dispatching by format.
/// Parquet is not supported (requires seeking).
#[cfg(feature = "async-streaming")]
fn infer_schema_from_reader<R: Read>(
    reader: R,
    format: &FileFormat,
    has_header: bool,
) -> Result<SchemaResult, DataProfilerError> {
    match format {
        FileFormat::Csv => infer_schema_from_csv_reader(reader, has_header),
        FileFormat::Json | FileFormat::Jsonl => {
            infer_schema_from_json_reader(BufReader::new(reader), format)
        }
        FileFormat::Parquet => Err(DataProfilerError::streaming_with_suggestion(
            "Parquet schema inference requires random access",
            "Use infer_schema() with a file path instead",
        )),
        // `Arrow` and any later variant have no reader on these paths.
        _ => Err(DataProfilerError::UnsupportedFormat {
            format: format.to_string(),
        }),
    }
}

/// Count rows from a generic reader, dispatching by format.
/// Always performs a full scan (no sampling — stream size is unknown).
#[cfg(feature = "async-streaming")]
fn count_from_reader<R: Read>(
    reader: R,
    format: &FileFormat,
) -> Result<RowCountEstimate, DataProfilerError> {
    let buf_reader = BufReader::new(reader);

    match format {
        FileFormat::Csv => {
            // Use the csv crate to count records properly — handles RFC 4180
            // quoted fields with embedded newlines, unlike raw line counting.
            // A quote opens a field only after the delimiter, so the count
            // needs the delimiter the file path detects too: read as comma, a
            // semicolon row `1;"a<newline>b"` counted as two records (#1172
            // review).
            let mut buf_reader = buf_reader;
            let (delimiter, head) = dataprof_csv::detect_delimiter_with_head(&mut buf_reader)?;
            let mut csv_reader = csv::ReaderBuilder::new()
                .has_headers(true)
                .flexible(true)
                .delimiter(delimiter)
                .from_reader(std::io::Cursor::new(head).chain(buf_reader));
            let mut count: u64 = 0;
            for result in csv_reader.records() {
                let _record = result?;
                count += 1;
            }
            Ok(RowCountEstimate {
                count,
                exact: true,
                method: CountMethod::StreamFullScan,
                count_time_ms: 0, // caller patches timing
                relative_error: None,
            })
        }
        FileFormat::Jsonl => {
            let mut count: u64 = 0;
            for line in buf_reader.lines() {
                let line = line.map_err(DataProfilerError::io_error)?;
                if !line.trim().is_empty() {
                    count += 1;
                }
            }
            Ok(RowCountEstimate {
                count,
                exact: true,
                method: CountMethod::StreamFullScan,
                count_time_ms: 0,
                relative_error: None,
            })
        }
        FileFormat::Json => {
            // Walk into the top-level array and count elements one-by-one
            // with IgnoredAny, keeping memory O(1) instead of buffering
            // the entire array into a Vec.
            use serde::de::{Deserializer as _, SeqAccess, Visitor};
            struct ArrayCountVisitor;
            impl<'de> Visitor<'de> for ArrayCountVisitor {
                type Value = u64;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a JSON array")
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<u64, A::Error> {
                    let mut count = 0u64;
                    while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                        count += 1;
                    }
                    Ok(count)
                }
            }
            // The same document the file route counts: Unicode White_Space
            // around the array, and nothing else after it (#1146).
            let mut reader = after_leading_white_space(buf_reader)?;
            let count = {
                let mut de = serde_json::Deserializer::from_reader(&mut reader);
                de.deserialize_seq(ArrayCountVisitor).map_err(|e| {
                    DataProfilerError::json_parsing_with_source(
                        format!("Failed to parse JSON array: {}", e),
                        e,
                    )
                })?
            };
            if !dataprof_json::record::rest_is_white_space(&mut reader)?.0 {
                return Err(DataProfilerError::json_parsing_error(
                    "Failed to parse JSON array: trailing characters after the closing ']'",
                ));
            }
            Ok(RowCountEstimate {
                count,
                exact: true,
                method: CountMethod::StreamFullScan,
                count_time_ms: 0,
                relative_error: None,
            })
        }
        FileFormat::Parquet => Err(DataProfilerError::streaming_with_suggestion(
            "Parquet row counting requires random access",
            "Use quick_row_count() with a file path instead",
        )),
        // `Arrow` and any later variant have no reader on these paths.
        _ => Err(DataProfilerError::UnsupportedFormat {
            format: format.to_string(),
        }),
    }
}

// ---------------------------------------------------------------------------
// Row count — per format
// ---------------------------------------------------------------------------

#[cfg(feature = "parquet")]
fn count_parquet(path: &Path, start: Instant) -> Result<RowCountEstimate, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;

    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| {
        DataProfilerError::parquet_with_source(format!("Failed to read Parquet metadata: {}", e), e)
    })?;

    let count = builder.metadata().file_metadata().num_rows() as u64;

    Ok(RowCountEstimate {
        count,
        exact: true,
        method: CountMethod::ParquetMetadata,
        relative_error: None,
        count_time_ms: start.elapsed().as_millis(),
    })
}

fn count_csv(path: &Path, start: Instant) -> Result<RowCountEstimate, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;
    let mut reader = BufReader::new(file);
    let (delimiter, head) = dataprof_csv::detect_delimiter_with_head(&mut reader)?;
    let count = dataprof_csv::row_count::csv_record_count(
        std::io::Cursor::new(head).chain(reader),
        delimiter,
        b'"',
    )?
    .saturating_sub(1);
    Ok(RowCountEstimate {
        count,
        exact: true,
        method: CountMethod::FullScan,
        count_time_ms: start.elapsed().as_millis(),
        relative_error: None,
    })
}

/// Exact JSONL row count via a full scan counting non-empty lines. Shared by
/// the small-file path and the large-file fallback when the prefix sample
/// yields no non-empty lines.
fn full_scan_jsonl<R: BufRead>(
    reader: R,
    start: Instant,
) -> Result<RowCountEstimate, DataProfilerError> {
    let mut count: u64 = 0;
    for line in reader.lines() {
        let line = line.map_err(DataProfilerError::io_error)?;
        if !line.trim().is_empty() {
            count += 1;
        }
    }

    Ok(RowCountEstimate {
        count,
        exact: true,
        method: CountMethod::FullScan,
        count_time_ms: start.elapsed().as_millis(),
        relative_error: None,
    })
}

/// Statistics from sampling row density at several offsets across a file.
struct MultiOffsetRowSample {
    /// Estimated total number of qualifying rows in the whole file (rows for
    /// which the caller's predicate returned true).
    estimated_rows: f64,
    /// Total number of qualifying rows actually measured across all windows.
    rows_sampled: u64,
    /// Approximate 1-sigma relative standard error of `estimated_rows`, or
    /// `None` when fewer than two windows produced data.
    relative_error: Option<f64>,
}

/// Estimate a file's total row count by sampling local row density (qualifying
/// rows per byte) at [`ROW_SAMPLE_WINDOWS`] evenly-spaced offsets, reading up to
/// [`ROW_SAMPLE_LINES_PER_WINDOW`] physical lines per window. The total number
/// of lines read matches the previous prefix-only sampler's budget
/// ([`ROW_SAMPLE_LINES`]).
///
/// `counts_as_row` decides which physical lines count toward the row total
/// (non-empty lines for JSONL). Every line's
/// bytes are counted regardless, so skipped lines (like JSONL blanks) still
/// lower the local density and are accounted for.
///
/// Each window represents an equal share of the file's *bytes*, so averaging
/// the per-window density is a Riemann sum of density over the byte axis — i.e.
/// `total_rows ≈ file_size · mean(density)`. This stays unbiased whatever the
/// row-length distribution. (Averaging line *lengths* instead would be
/// length-biased: uniform byte offsets over-weight long rows, undercounting.)
///
/// Windows are probed at the *center* of each byte slice (midpoint rule), not
/// its leading edge: with a monotone row-length gradient a left-edge sample is
/// a left Riemann sum with O(1/W) bias, whereas centered samples give the
/// O(1/W²) midpoint rule. Every window seeks mid-file, so each discards the
/// partial line it lands in before measuring whole lines.
fn sample_row_density_multi_offset(
    path: &Path,
    file_size: u64,
    counts_as_row: impl Fn(&str) -> bool,
) -> Result<MultiOffsetRowSample, DataProfilerError> {
    let mut file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;

    let window_span = file_size / ROW_SAMPLE_WINDOWS as u64;
    // Per-window row density in qualifying rows per byte.
    let mut densities: Vec<f64> = Vec::with_capacity(ROW_SAMPLE_WINDOWS);
    let mut total_rows: u64 = 0;

    for w in 0..ROW_SAMPLE_WINDOWS {
        let offset = window_span * w as u64 + window_span / 2;
        file.seek(SeekFrom::Start(offset))
            .map_err(DataProfilerError::io_error)?;
        let mut reader = BufReader::new(&mut file);

        // Each window seeks into the middle of the file and most likely lands
        // inside a line; discard that partial remainder so we only measure
        // whole lines starting at the next boundary.
        {
            let mut partial = String::new();
            reader
                .read_line(&mut partial)
                .map_err(DataProfilerError::io_error)?;
        }

        let mut win_bytes: u64 = 0;
        let mut win_rows: u64 = 0;
        for _ in 0..ROW_SAMPLE_LINES_PER_WINDOW {
            let mut line = String::new();
            // `read_line` keeps the line terminator, so byte accounting matches
            // the on-disk length (including `\r\n`) without a manual +1.
            let n = reader
                .read_line(&mut line)
                .map_err(DataProfilerError::io_error)?;
            if n == 0 {
                break; // EOF
            }
            win_bytes += n as u64;
            if counts_as_row(&line) {
                win_rows += 1;
            }
        }

        if win_bytes > 0 {
            densities.push(win_rows as f64 / win_bytes as f64);
            total_rows += win_rows;
        }
    }

    let mean_density = if densities.is_empty() {
        0.0
    } else {
        densities.iter().sum::<f64>() / densities.len() as f64
    };
    let estimated_rows = file_size as f64 * mean_density;

    // Estimate the uncertainty from the spread of per-window densities. The
    // standard error of the mean density propagates directly to the relative
    // error of `file_size · mean_density`.
    let relative_error = if densities.len() >= 2 && mean_density > 0.0 {
        let k = densities.len() as f64;
        let variance = densities
            .iter()
            .map(|d| (d - mean_density).powi(2))
            .sum::<f64>()
            / (k - 1.0);
        let std_err = (variance / k).sqrt();
        Some((std_err / mean_density).min(1.0))
    } else {
        None
    };

    Ok(MultiOffsetRowSample {
        estimated_rows,
        rows_sampled: total_rows,
        relative_error,
    })
}

fn count_json(
    path: &Path,
    format: FileFormat,
    start: Instant,
) -> Result<RowCountEstimate, DataProfilerError> {
    let metadata = fs::metadata(path).map_err(|error| map_io_error(path, error))?;
    let file_size = metadata.len();

    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;

    match format {
        FileFormat::Jsonl => {
            if is_single_root_json_object(path)? {
                return Ok(RowCountEstimate {
                    count: 1,
                    exact: true,
                    method: CountMethod::FullScan,
                    count_time_ms: start.elapsed().as_millis(),
                    relative_error: None,
                });
            }

            let reader = BufReader::new(file);

            if file_size < FULL_SCAN_THRESHOLD {
                return full_scan_jsonl(reader, start);
            }

            // Sampling — multi-offset row-density estimate, same technique as
            // the CSV path (see #428), counting only non-empty lines as records
            // so a run of blank lines does not skew the estimate.
            let sample =
                sample_row_density_multi_offset(path, file_size, |line| !line.trim().is_empty())?;

            if sample.rows_sampled == 0 {
                // No non-empty line was observed in any window; the records may
                // start past every probe, or the whole file may be blank. Fall
                // back to an exact scan instead of a fabricated `exact` zero.
                return full_scan_jsonl(reader, start);
            }

            // No header line in JSONL, so the estimate is the record count.
            let count = sample.estimated_rows.round() as u64;

            Ok(RowCountEstimate {
                count,
                exact: false,
                method: CountMethod::Sampling,
                count_time_ms: start.elapsed().as_millis(),
                relative_error: sample.relative_error,
            })
        }
        _ => {
            if is_single_root_json_object(path)? {
                return Ok(RowCountEstimate {
                    count: 1,
                    exact: true,
                    method: CountMethod::FullScan,
                    count_time_ms: start.elapsed().as_millis(),
                    relative_error: None,
                });
            }

            // JSON array — streaming count. We deserialize each element as
            // IgnoredAny which skips the value without allocating, keeping
            // memory usage constant regardless of array size. The Unicode
            // White_Space around the array is skipped as the profiler's
            // scanner skips it, so both count the same document (#1146).
            let mut reader = after_leading_white_space(BufReader::new(file))?;
            let array_error = |e: serde_json::Error| {
                DataProfilerError::json_parsing_with_source(
                    format!("Failed to parse JSON array: {}", e),
                    e,
                )
            };
            let arr = {
                let mut deserializer = serde_json::Deserializer::from_reader(&mut reader);
                Vec::<serde::de::IgnoredAny>::deserialize(&mut deserializer).map_err(array_error)?
            };
            if !dataprof_json::record::rest_is_white_space(&mut reader)?.0 {
                return Err(DataProfilerError::json_parsing_error(
                    "Failed to parse JSON array: trailing characters after the closing ']'",
                ));
            }

            Ok(RowCountEstimate {
                count: arr.len() as u64,
                exact: true,
                method: CountMethod::FullScan,
                count_time_ms: start.elapsed().as_millis(),
                relative_error: None,
            })
        }
    }
}

fn is_single_root_json_object(path: &Path) -> Result<bool, DataProfilerError> {
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;
    let mut reader = after_leading_white_space(BufReader::new(file))?;
    if reader.fill_buf().map_err(DataProfilerError::from)?.first() != Some(&b'{') {
        return Ok(false);
    }

    // serde_json reads its input a byte at a time and stops at the closing
    // brace, so the reader is left right after the object.
    let parsed = {
        let mut deserializer = serde_json::Deserializer::from_reader(&mut reader);
        serde::de::IgnoredAny::deserialize(&mut deserializer).is_ok()
    };
    Ok(parsed && dataprof_json::record::rest_is_white_space(&mut reader)?.0)
}

/// `reader` past the Unicode White_Space at its start, which the profiler's
/// JSON scanner skips around a document and serde_json does not (#1146). A
/// character split across reads that is not white space is chained back.
fn after_leading_white_space<R: BufRead>(
    mut reader: R,
) -> Result<std::io::Chain<std::io::Cursor<Vec<u8>>, R>, DataProfilerError> {
    let leading = dataprof_json::record::skip_leading_white_space(&mut reader)?;
    Ok(std::io::Cursor::new(leading.pending).chain(reader))
}

fn analyze_structure_csv(
    path: &Path,
    max_rows: usize,
) -> Result<StructureReport, DataProfilerError> {
    let start = Instant::now();
    let delimiter = dataprof_csv::detect_delimiter_from_path(path).ok();
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;

    let mut config = CsvParserConfig::default().max_rows(Some(max_rows));
    if let Some(delimiter) = delimiter {
        config = config.with_delimiter(delimiter);
    }

    let (profiles, column_stats, rows_sampled, _) =
        dataprof_csv::analyze_csv_from_reader(file, &config)?;
    let row_count = if rows_sampled < max_rows {
        exact_row_count_from_sample(rows_sampled, start.elapsed().as_millis())
    } else {
        quick_row_count_with_format(path, FileFormat::Csv)?
    };
    let columns = structure_columns_from_profiles(&profiles, &column_stats, "sample");

    let (source_exhausted, truncated, truncation_reason) =
        sample_status(&row_count, rows_sampled, max_rows);
    let warnings = structure_warnings(&row_count, truncated, None);

    Ok(StructureReport {
        source: path.display().to_string(),
        format: FileFormat::Csv,
        row_count,
        rows_sampled,
        source_exhausted,
        truncated,
        truncation_reason,
        delimiter: delimiter.map(delimiter_to_string),
        columns,
        warnings,
    })
}

fn analyze_structure_json(
    path: &Path,
    format: FileFormat,
    max_rows: usize,
) -> Result<StructureReport, DataProfilerError> {
    let start = Instant::now();
    let file = fs::File::open(path).map_err(|error| map_io_error(path, error))?;
    let reader = BufReader::new(file);
    let config = match format {
        FileFormat::Jsonl => JsonParserConfig::jsonl().with_max_rows(max_rows),
        FileFormat::Json => JsonParserConfig::json_document().with_max_rows(max_rows),
        _ => JsonParserConfig::default().with_max_rows(max_rows),
    };

    // Profiles arrive in first-seen source order, the public ordering contract
    // for JSON/JSONL. Do not re-sort them.
    let (profiles, column_stats, rows_sampled, malformed_lines, detected_format) =
        dataprof_json::analyze_json_from_reader(reader, &config)?;

    let row_count = if rows_sampled < max_rows && malformed_lines == 0 {
        exact_row_count_from_sample(rows_sampled, start.elapsed().as_millis())
    } else {
        quick_row_count_with_format(path, format)?
    };
    let (source_exhausted, truncated, truncation_reason) =
        sample_status(&row_count, rows_sampled, max_rows);
    let warnings = structure_warnings(&row_count, truncated, Some(malformed_lines));

    Ok(StructureReport {
        source: path.display().to_string(),
        format: detected_format,
        row_count,
        rows_sampled,
        source_exhausted,
        truncated,
        truncation_reason,
        delimiter: None,
        columns: structure_columns_from_profiles(&profiles, &column_stats, "sample"),
        warnings,
    })
}

fn analyze_structure_parquet(
    path: &Path,
    max_rows: usize,
) -> Result<StructureReport, DataProfilerError> {
    #[cfg(feature = "parquet")]
    {
        let scan = parquet_scan(path, Instant::now(), max_rows, true)?;
        let row_count = quick_row_count_with_format(path, FileFormat::Parquet)?;
        let ParquetScan {
            schema,
            value_typed,
            null_counts,
            total_rows,
        } = scan;

        // Provenance is per column, because a Parquet file is typed from both
        // sources: the encoding answers for an already-typed column, a bounded
        // value sample for a text one. Labelling a sampled column "metadata"
        // would claim a stability the sample does not have.
        //
        // The counters are a separate question from the type, and their answer
        // is narrower: `total_count` and `null_count` describe the whole file
        // or are absent, never a prefix (#700). Distinct counts have no
        // whole-file source at all — the footer does not carry one — so they
        // stay `None`, which is this repo's "not analyzed".
        let columns = schema
            .columns
            .into_iter()
            .map(|column| {
                let provenance = if value_typed.contains(&column.name) {
                    "sample"
                } else {
                    "metadata"
                };
                let null_count = null_counts.get(&column.name).copied();
                StructureColumnSummary {
                    name: column.name,
                    data_type: column.data_type,
                    total_count: Some(total_rows),
                    null_count,
                    null_ratio: null_count.and_then(|nulls| ratio(nulls, total_rows)),
                    unique_count: None,
                    uniqueness_ratio: None,
                    distinct_count_approximate: None,
                    provenance: provenance.to_string(),
                }
            })
            .collect();

        // Only the sampled columns can be truncated; a file with nothing to
        // sample is exhausted by its metadata, as it was before (#693).
        let truncated = !schema.schema_stable;
        let warnings = structure_warnings(&row_count, truncated, None);

        Ok(StructureReport {
            source: path.display().to_string(),
            format: FileFormat::Parquet,
            row_count,
            rows_sampled: schema.rows_sampled,
            source_exhausted: !truncated,
            truncated,
            truncation_reason: truncated.then(|| format!("max_rows({max_rows})")),
            delimiter: None,
            columns,
            warnings,
        })
    }

    #[cfg(not(feature = "parquet"))]
    {
        let _ = (path, max_rows);
        Err(DataProfilerError::UnsupportedFormat {
            format: "parquet (enable the `parquet` feature)".to_string(),
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn structure_columns_from_profiles(
    profiles: &[ColumnProfile],
    column_stats: &StreamingColumnCollection,
    provenance: &str,
) -> Vec<StructureColumnSummary> {
    profiles
        .iter()
        .map(|profile| {
            let total_count = profile.total_count;
            let null_ratio = ratio(profile.null_count, total_count);
            let uniqueness_ratio = profile
                .unique_count
                .and_then(|unique| ratio(unique, total_count));
            // The flag qualifies a count, so it is absent with the count: a
            // nested column is counted but has no distinct count (#637).
            let distinct_count_approximate = profile.unique_count.and_then(|_| {
                column_stats
                    .get_column_stats(&profile.name)
                    .map(|stats| stats.unique_count_is_approximate())
            });

            StructureColumnSummary {
                name: profile.name.clone(),
                data_type: profile.data_type.clone(),
                total_count: Some(total_count),
                null_count: Some(profile.null_count),
                null_ratio,
                unique_count: profile.unique_count,
                uniqueness_ratio,
                distinct_count_approximate,
                provenance: provenance.to_string(),
            }
        })
        .collect()
}

fn ratio(numerator: usize, denominator: usize) -> Option<f64> {
    if denominator == 0 {
        None
    } else {
        Some(numerator as f64 / denominator as f64)
    }
}

fn exact_row_count_from_sample(rows_sampled: usize, count_time_ms: u128) -> RowCountEstimate {
    RowCountEstimate {
        count: rows_sampled as u64,
        exact: true,
        method: CountMethod::FullScan,
        count_time_ms,
        relative_error: None,
    }
}

fn sample_status(
    row_count: &RowCountEstimate,
    rows_sampled: usize,
    max_rows: usize,
) -> (bool, bool, Option<String>) {
    let truncated = if row_count.exact {
        (rows_sampled as u64) < row_count.count
    } else {
        rows_sampled >= max_rows
    };
    let truncation_reason = truncated.then(|| format!("max_rows({max_rows})"));
    (!truncated, truncated, truncation_reason)
}

fn structure_warnings(
    row_count: &RowCountEstimate,
    truncated: bool,
    malformed_lines: Option<usize>,
) -> Vec<String> {
    let mut warnings = Vec::new();
    if !row_count.exact {
        warnings.push("row_count_estimated".to_string());
    }
    if truncated {
        warnings.push("structure_sample_truncated".to_string());
    }
    if let Some(count) = malformed_lines.filter(|count| *count > 0) {
        warnings.push(format!("malformed_lines_skipped:{count}"));
    }
    warnings
}

fn delimiter_to_string(delimiter: u8) -> String {
    match delimiter {
        b'\t' => "\t".to_string(),
        b'\n' => "\\n".to_string(),
        b'\r' => "\\r".to_string(),
        byte => char::from(byte).to_string(),
    }
}

/// Build a schema from the profiles the parser already produced.
///
/// Profiles are one per declared column, in first-seen source order: the CSV
/// header order, or the public ordering contract for JSON/JSONL. Do not re-sort
/// them. Reading the type off the profile keeps `infer_schema` and `profile`
/// from ever naming a column's type differently, and leaves no column to drop
/// or default.
fn schema_from_profiles(
    profiles: &[ColumnProfile],
    rows_sampled: usize,
    truncated: bool,
    elapsed_ms: u128,
) -> SchemaResult {
    let columns = profiles
        .iter()
        .map(|profile| ColumnSchema {
            name: profile.name.clone(),
            data_type: profile.data_type.clone(),
        })
        .collect();

    // schema_stable is true when the sample scan reached EOF — the whole
    // source was consumed. The parsers probe
    // one record past SCHEMA_SAMPLE_ROWS so a file with exactly `cap` rows is
    // not mistaken for a truncated one (gh #553).
    let schema_stable = !truncated;

    SchemaResult {
        columns,
        rows_sampled,
        inference_time_ms: elapsed_ms,
        schema_stable,
    }
}

// ---------------------------------------------------------------------------
// Async wrappers (feature: async-streaming)
// ---------------------------------------------------------------------------

#[cfg(feature = "async-streaming")]
pub async fn infer_schema_async<P: AsRef<Path> + Send + 'static>(
    path: P,
) -> Result<SchemaResult, DataProfilerError> {
    tokio::task::spawn_blocking(move || infer_schema(path))
        .await
        .map_err(|e| {
            DataProfilerError::streaming_error(&format!("Schema inference task failed: {}", e))
        })?
}

#[cfg(feature = "async-streaming")]
pub async fn quick_row_count_async<P: AsRef<Path> + Send + 'static>(
    path: P,
) -> Result<RowCountEstimate, DataProfilerError> {
    tokio::task::spawn_blocking(move || quick_row_count(path))
        .await
        .map_err(|e| DataProfilerError::streaming_error(&format!("Row count task failed: {}", e)))?
}

// ---------------------------------------------------------------------------
// True async streaming (feature: async-streaming)
// ---------------------------------------------------------------------------

/// Infer schema from any async byte stream.
///
/// True async — no file path needed. Reads up to 1000 rows for
/// CSV/JSON/JSONL. Parquet is not supported (requires seeking).
///
/// # Example
/// ```no_run
/// use dataprof_core::FileFormat;
/// use dataprof_runtime::{AsyncSourceInfo, BytesSource};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let csv = b"name,age\nAlice,30\nBob,25\n";
/// let source = BytesSource::new(
///     bytes::Bytes::from_static(csv),
///     AsyncSourceInfo::new("api-body", FileFormat::Csv),
/// );
/// let schema = dataprof_partial::infer_schema_stream(source).await?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "async-streaming")]
pub async fn infer_schema_stream(
    source: impl dataprof_runtime::AsyncDataSource,
) -> Result<SchemaResult, DataProfilerError> {
    let info = source.source_info();
    let format = info.format.clone();
    let has_header = info.has_header.unwrap_or(true);

    let start = Instant::now();
    let async_reader = source.into_async_read().await?;
    let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);

    let mut result = tokio::task::spawn_blocking(move || {
        infer_schema_from_reader(sync_reader, &format, has_header)
    })
    .await
    .map_err(|e| {
        DataProfilerError::streaming_error(&format!("Schema inference task failed: {}", e))
    })??;

    result.inference_time_ms = start.elapsed().as_millis();
    Ok(result)
}

/// Quick row count from any async byte stream.
///
/// True async — always a full scan (no sampling, since stream size is unknown).
/// Parquet is not supported (requires seeking).
///
/// # Example
/// ```no_run
/// use dataprof_core::FileFormat;
/// use dataprof_runtime::{AsyncSourceInfo, BytesSource};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let csv = b"name,age\nAlice,30\nBob,25\n";
/// let source = BytesSource::new(
///     bytes::Bytes::from_static(csv),
///     AsyncSourceInfo::new("api-body", FileFormat::Csv),
/// );
/// let est = dataprof_partial::quick_row_count_stream(source).await?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "async-streaming")]
pub async fn quick_row_count_stream(
    source: impl dataprof_runtime::AsyncDataSource,
) -> Result<RowCountEstimate, DataProfilerError> {
    let info = source.source_info();
    let format = info.format.clone();

    let start = Instant::now();
    let async_reader = source.into_async_read().await?;
    let sync_reader = tokio_util::io::SyncIoBridge::new(async_reader);

    let mut result = tokio::task::spawn_blocking(move || count_from_reader(sync_reader, &format))
        .await
        .map_err(|e| {
            DataProfilerError::streaming_error(&format!("Row count task failed: {}", e))
        })??;

    result.count_time_ms = start.elapsed().as_millis();
    Ok(result)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use dataprof_core::DataType;
    use std::io::Write;
    use tempfile::NamedTempFile;

    fn write_temp_csv(content: &str) -> NamedTempFile {
        let mut f = NamedTempFile::with_suffix(".csv").unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f.flush().unwrap();
        f
    }

    fn write_temp_jsonl(content: &str) -> NamedTempFile {
        let mut f = NamedTempFile::with_suffix(".jsonl").unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f.flush().unwrap();
        f
    }

    fn write_temp_json(content: &str) -> NamedTempFile {
        let mut f = NamedTempFile::with_suffix(".json").unwrap();
        f.write_all(content.as_bytes()).unwrap();
        f.flush().unwrap();
        f
    }

    #[test]
    fn test_infer_schema_csv() {
        let f = write_temp_csv("name,age,salary\nAlice,30,50000.5\nBob,25,60000.0\n");
        let result = infer_schema(f.path()).unwrap();

        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0].name, "name");
        assert_eq!(result.columns[0].data_type, DataType::String);
        assert_eq!(result.columns[1].name, "age");
        assert_eq!(result.columns[1].data_type, DataType::Integer);
        assert_eq!(result.columns[2].name, "salary");
        assert_eq!(result.columns[2].data_type, DataType::Float);
        assert!(result.rows_sampled > 0);
    }

    #[test]
    fn test_infer_schema_header_only_csv_preserves_declared_columns() {
        let f = write_temp_csv("name,age\n");

        let schema = infer_schema(f.path()).unwrap();
        let structure = analyze_structure(f.path(), None).unwrap();

        assert_eq!(schema.rows_sampled, 0);
        assert!(schema.schema_stable);
        assert_eq!(
            schema
                .columns
                .iter()
                .map(|column| (column.name.as_str(), column.data_type.clone()))
                .collect::<Vec<_>>(),
            vec![("name", DataType::String), ("age", DataType::String),]
        );
        assert_eq!(
            schema
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            structure
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>()
        );
        for column in &structure.columns {
            assert_eq!(column.data_type, DataType::String);
            assert_eq!(column.total_count, Some(0));
            assert_eq!(column.null_count, Some(0));
            assert_eq!(column.null_ratio, None);
            assert_eq!(column.unique_count, Some(0));
            assert_eq!(column.uniqueness_ratio, None);
            assert_eq!(column.distinct_count_approximate, Some(false));
            assert_eq!(column.provenance, "sample");
        }
    }

    #[test]
    fn test_infer_schema_empty_json_formats_have_no_columns() {
        for (label, file) in [
            ("json", write_temp_json("[]")),
            ("jsonl", write_temp_jsonl("")),
        ] {
            let schema = infer_schema(file.path()).unwrap();

            assert_eq!(schema.rows_sampled, 0, "{label}");
            assert!(schema.schema_stable, "{label}");
            assert!(schema.columns.is_empty(), "{label}");
        }
    }

    #[test]
    fn test_infer_schema_csv_with_dates() {
        let f =
            write_temp_csv("id,hired\n1,2023-01-15\n2,2023-02-20\n3,2023-03-25\n4,2023-04-10\n");
        let result = infer_schema(f.path()).unwrap();

        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0].data_type, DataType::Integer);
        assert_eq!(result.columns[1].data_type, DataType::Date);
    }

    #[test]
    fn test_infer_schema_schema_stable_boundary_at_sample_cap() {
        // gh #553: a file with exactly SCHEMA_SAMPLE_ROWS rows is read in full
        // and must report schema_stable; cap + 1 rows is truncated and must not.
        let cap = SCHEMA_SAMPLE_ROWS;
        let mut rows = String::from("a,b\n");
        for i in 0..cap {
            rows.push_str(&format!("{i},x{i}\n"));
        }
        let exact = write_temp_csv(&rows);
        let schema = infer_schema(exact.path()).unwrap();
        assert_eq!(schema.rows_sampled, cap);
        assert!(schema.schema_stable);

        let mut rows = String::from("a,b\n");
        for i in 0..=cap {
            rows.push_str(&format!("{i},x{i}\n"));
        }
        let over = write_temp_csv(&rows);
        let schema = infer_schema(over.path()).unwrap();
        assert_eq!(schema.rows_sampled, cap);
        assert!(!schema.schema_stable);
    }

    #[test]
    fn test_infer_schema_jsonl() {
        let f = write_temp_jsonl(
            r#"{"name":"Alice","age":30}
{"name":"Bob","age":25}
"#,
        );
        let result = infer_schema(f.path()).unwrap();

        assert_eq!(result.columns.len(), 2);
        // Source field order, not alphabetical.
        assert_eq!(result.columns[0].name, "name");
        assert_eq!(result.columns[1].name, "age");
    }

    #[test]
    fn test_infer_schema_json_array() {
        let f = write_temp_json(r#"[{"x":1,"y":"hello"},{"x":2,"y":"world"}]"#);
        let result = infer_schema(f.path()).unwrap();

        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0].name, "x");
        assert_eq!(result.columns[1].name, "y");
    }

    #[cfg(feature = "parquet")]
    #[test]
    fn test_infer_schema_parquet() {
        use arrow::array::{Float64Array, Int32Array, StringArray};
        use arrow::datatypes::{DataType as ArrowDT, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Schema::new(vec![
            Field::new("id", ArrowDT::Int32, false),
            Field::new("score", ArrowDT::Float64, false),
            Field::new("label", ArrowDT::Utf8, false),
        ]);

        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![
                std::sync::Arc::new(Int32Array::from(vec![1, 2])),
                std::sync::Arc::new(Float64Array::from(vec![1.5, 2.5])),
                std::sync::Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let mut f = NamedTempFile::with_suffix(".parquet").unwrap();
        {
            let mut writer = ArrowWriter::try_new(&mut f, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let result = infer_schema(f.path()).unwrap();
        // Two rows read: the `label` column is `Utf8`, so only its values say
        // what it holds. The typed columns cost no read (#693).
        assert_eq!(result.rows_sampled, 2);
        assert!(result.schema_stable);
        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0].name, "id");
        assert_eq!(result.columns[0].data_type, DataType::Integer);
        assert_eq!(result.columns[1].name, "score");
        assert_eq!(result.columns[1].data_type, DataType::Float);
        assert_eq!(result.columns[2].name, "label");
        assert_eq!(result.columns[2].data_type, DataType::String);
    }

    #[test]
    fn test_quick_row_count_csv_small() {
        let f = write_temp_csv("a,b\n1,2\n3,4\n5,6\n");
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::FullScan);
    }

    #[test]
    fn test_quick_row_count_csv_with_quoted_newlines() {
        let f = write_temp_csv("id,text\n1,\"hello\"\n2,\"line1\nline2\"\n3,\"bye\"\n");
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::FullScan);
    }

    #[test]
    fn test_quick_row_count_csv_with_inconsistent_fields() {
        let f = write_temp_csv("a,b\n1,2\n3,4,5\n6,7\n");
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::FullScan);
    }

    #[test]
    fn test_quick_row_count_jsonl() {
        let f = write_temp_jsonl("{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n");
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::FullScan);
    }

    /// Write a CSV larger than the former sampling threshold. `grow` makes
    /// each row's filler length increase with the
    /// row index, reproducing the short-early / long-late bias of autoincrement
    /// ids and growing timestamps (issue #428). Returns the exact data-row count.
    fn write_large_csv(grow: bool) -> (NamedTempFile, u64) {
        use std::io::BufWriter;
        let mut f = NamedTempFile::with_suffix(".csv").unwrap();
        let mut rows: u64 = 0;
        {
            let mut w = BufWriter::new(f.as_file_mut());
            w.write_all(b"id,payload\n").unwrap();
            let mut written: u64 = "id,payload\n".len() as u64;
            let target = FULL_SCAN_THRESHOLD + 1024 * 1024; // ~1 MB over threshold
            while written < target {
                let filler = if grow {
                    // 8..~108 chars as the file progresses.
                    8 + (rows / 2_000) as usize
                } else {
                    32
                };
                let line = format!("{},{}\n", rows, "x".repeat(filler));
                w.write_all(line.as_bytes()).unwrap();
                written += line.len() as u64;
                rows += 1;
            }
        }
        f.flush().unwrap();
        (f, rows)
    }

    #[test]
    fn test_quick_row_count_large_csv_uniform_is_exact() {
        let (f, actual) = write_large_csv(false);
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.method, CountMethod::FullScan);
        assert!(result.exact);

        assert_eq!(result.count, actual);
        assert_eq!(result.relative_error, None);
    }

    #[test]
    fn test_quick_row_count_large_csv_growing_rows_is_exact() {
        // With prefix-only sampling the short early rows made
        // `file_size / avg_row_len` overestimate by ~9%. Counting complete
        // records removes that bias.
        let (f, actual) = write_large_csv(true);
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.method, CountMethod::FullScan);
        assert!(result.exact);
        assert_eq!(result.count, actual);
        assert_eq!(result.relative_error, None);
    }

    #[test]
    fn test_exact_counts_have_no_relative_error() {
        let f = write_temp_csv("a,b\n1,2\n3,4\n");
        let result = quick_row_count(f.path()).unwrap();
        assert!(result.exact);
        assert_eq!(result.relative_error, None);
    }

    #[test]
    fn test_quick_row_count_csv_single_large_record_is_exact() {
        // A header and one data field larger than the old sampling-window
        // grid still count as one data record.
        let mut f = NamedTempFile::with_suffix(".csv").unwrap();
        writeln!(f, "data").unwrap();
        let big = "x".repeat(FULL_SCAN_THRESHOLD as usize + 1024 * 1024);
        writeln!(f, "{big}").unwrap();
        f.flush().unwrap();

        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.method, CountMethod::FullScan);
        assert!(result.exact);
        assert_eq!(result.count, 1);
        assert_eq!(result.relative_error, None);
    }

    /// Write a JSONL file larger than `FULL_SCAN_THRESHOLD` so `count_json`
    /// takes the sampling branch. `grow` makes each record's payload length
    /// increase with its index, reproducing the short-early / long-late bias.
    /// Returns the exact record count.
    fn write_large_jsonl(grow: bool) -> (NamedTempFile, u64) {
        use std::io::BufWriter;
        let mut f = NamedTempFile::with_suffix(".jsonl").unwrap();
        let mut rows: u64 = 0;
        {
            let mut w = BufWriter::new(f.as_file_mut());
            let mut written: u64 = 0;
            let target = FULL_SCAN_THRESHOLD + 1024 * 1024;
            while written < target {
                let filler = if grow {
                    8 + (rows / 2_000) as usize
                } else {
                    24
                };
                let line = format!("{{\"id\":{rows},\"v\":\"{}\"}}\n", "x".repeat(filler));
                w.write_all(line.as_bytes()).unwrap();
                written += line.len() as u64;
                rows += 1;
            }
        }
        f.flush().unwrap();
        (f, rows)
    }

    #[test]
    fn test_quick_row_count_jsonl_sampling_growing_rows_not_biased() {
        // Multi-offset density sampling should keep the estimate within a few
        // percent of the true record count despite the growing-row-length bias
        // that skewed the old prefix-only JSONL sampler.
        let (f, actual) = write_large_jsonl(true);
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.method, CountMethod::Sampling);
        let err = (result.count as f64 - actual as f64).abs() / actual as f64;
        assert!(
            err < 0.03,
            "JSONL multi-offset estimate off by {:.2}% (count={}, actual={})",
            err * 100.0,
            result.count,
            actual
        );
        assert!(result.relative_error.is_some());
    }

    #[test]
    fn test_quick_row_count_jsonl_blank_prefix_not_undercounted() {
        // A run of blank lines longer than a single sampling window ahead of the
        // records must not drag the estimate down: the density sampler counts
        // only non-empty lines while still charging the blank bytes, and probes
        // the whole file rather than just the prefix.
        use std::io::BufWriter;
        let (data_f, data_rows) = write_large_jsonl(false);
        let mut f = NamedTempFile::with_suffix(".jsonl").unwrap();
        {
            let mut w = BufWriter::new(f.as_file_mut());
            for _ in 0..(ROW_SAMPLE_LINES + 100) {
                w.write_all(b"\n").unwrap();
            }
            let data = std::fs::read(data_f.path()).unwrap();
            w.write_all(&data).unwrap();
        }
        f.flush().unwrap();

        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.method, CountMethod::Sampling);
        let err = (result.count as f64 - data_rows as f64).abs() / data_rows as f64;
        assert!(
            err < 0.05,
            "blank-prefix estimate off by {:.2}% (count={}, actual={})",
            err * 100.0,
            result.count,
            data_rows
        );
    }

    #[test]
    fn test_quick_row_count_jsonl_all_blank_falls_back_to_exact() {
        // A large file whose every sampling window sees only blank lines yields
        // no sampled record, so the count must come from an exact full scan (0
        // records here) rather than a divide-by-zero or fabricated estimate.
        use std::io::BufWriter;
        let mut f = NamedTempFile::with_suffix(".jsonl").unwrap();
        {
            let mut w = BufWriter::new(f.as_file_mut());
            let block = vec![b'\n'; 1024 * 1024];
            for _ in 0..((FULL_SCAN_THRESHOLD / (1024 * 1024)) + 2) {
                w.write_all(&block).unwrap();
            }
        }
        f.flush().unwrap();

        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.method, CountMethod::FullScan);
        assert!(result.exact);
        assert_eq!(result.count, 0);
        assert_eq!(result.relative_error, None);
    }

    #[test]
    fn test_quick_row_count_json_array() {
        let f = write_temp_json(r#"[{"a":1},{"a":2},{"a":3}]"#);
        let result = quick_row_count(f.path()).unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
    }

    // --- Issue #290: count_json with single root objects ---

    #[test]
    fn test_count_json_single_object_via_jsonl_format() {
        // A '{'-starting file passed as FileFormat::Jsonl must return 1, not line count.
        let f = write_temp_jsonl(r#"{"type":"FeatureCollection","features":[1,2,3]}"#);
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 1);
        assert!(result.exact);
    }

    #[test]
    fn test_count_json_single_object_pretty_printed_via_jsonl_format() {
        // Pretty-printed single object (many lines) must not return line count.
        let content = "{\n  \"type\": \"FeatureCollection\",\n  \"features\": [\n    1,\n    2,\n    3\n  ]\n}\n";
        let f = write_temp_jsonl(content);
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 1);
        assert!(result.exact);
    }

    #[test]
    fn test_count_json_single_object_via_json_format() {
        // A root-object .json file (not an array) must return 1, not an error.
        let f = write_temp_json(r#"{"type":"FeatureCollection","features":[1,2,3]}"#);
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 1);
        assert!(result.exact);
    }

    #[test]
    fn test_count_json_array_unchanged() {
        // JSON array count must be unaffected by the fix.
        let f = write_temp_json(r#"[{"x":1},{"x":2},{"x":3}]"#);
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 3);
        assert!(result.exact);
    }

    #[test]
    fn test_count_jsonl_multi_object_unchanged() {
        // Multi-object JSONL must still be counted correctly.
        let f = write_temp_jsonl("{\"x\":1}\n{\"x\":2}\n{\"x\":3}\n");
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 3);
        assert!(result.exact);
    }

    #[test]
    fn test_count_jsonl_leading_blank_lines_unchanged() {
        let f = write_temp_jsonl("\n\n{\"x\":1}\n{\"x\":2}\n");
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 2);
        assert!(result.exact);
    }

    #[test]
    fn test_count_json_single_object_with_large_leading_whitespace() {
        let content = format!("{}{{\"x\":1}}", " ".repeat(10_000));
        let f = write_temp_jsonl(&content);
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 1);
        assert!(result.exact);
    }

    #[cfg(feature = "parquet")]
    #[test]
    fn test_quick_row_count_parquet() {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType as ArrowDT, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Schema::new(vec![Field::new("id", ArrowDT::Int32, false)]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]))],
        )
        .unwrap();

        let mut f = NamedTempFile::with_suffix(".parquet").unwrap();
        {
            let mut writer = ArrowWriter::try_new(&mut f, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 5);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::ParquetMetadata);
    }

    #[test]
    fn test_quick_row_count_empty_csv() {
        let f = write_temp_csv("a,b\n");
        let result = quick_row_count(f.path()).unwrap();
        assert_eq!(result.count, 0);
    }

    #[test]
    fn test_analyze_structure_csv() {
        let f = write_temp_csv("name,age\nAlice,30\nBob,\nCharlie,40\n");
        let report = analyze_structure(f.path(), Some(10)).unwrap();

        assert_eq!(report.format, FileFormat::Csv);
        assert_eq!(report.row_count.count, 3);
        assert!(report.row_count.exact);
        assert_eq!(report.rows_sampled, 3);
        assert!(report.source_exhausted);
        assert!(!report.truncated);
        assert_eq!(report.delimiter.as_deref(), Some(","));

        let age = report.columns.iter().find(|col| col.name == "age").unwrap();
        assert_eq!(age.data_type, DataType::Integer);
        assert_eq!(age.total_count, Some(3));
        assert_eq!(age.null_count, Some(1));
        assert!((age.null_ratio.unwrap() - (1.0 / 3.0)).abs() < 0.001);
        assert_eq!(age.provenance, "sample");
    }

    #[test]
    fn test_analyze_structure_jsonl() {
        let f = write_temp_jsonl(
            r#"{"name":"Alice","age":30}
{"name":"Bob","age":25}
"#,
        );
        let report = analyze_structure(f.path(), Some(10)).unwrap();

        assert_eq!(report.format, FileFormat::Jsonl);
        assert_eq!(report.row_count.count, 2);
        assert_eq!(report.rows_sampled, 2);
        assert_eq!(report.columns.len(), 2);
        assert!(report.columns.iter().any(|col| col.name == "age"));
    }

    #[test]
    fn test_analyze_structure_json_array() {
        let f = write_temp_json(r#"[{"x":1,"y":"a"},{"x":2,"y":"b"}]"#);
        let report = analyze_structure(f.path(), Some(10)).unwrap();

        assert_eq!(report.format, FileFormat::Json);
        assert_eq!(report.row_count.count, 2);
        assert_eq!(report.rows_sampled, 2);
        assert_eq!(
            report
                .columns
                .iter()
                .map(|col| col.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x", "y"]
        );
    }

    #[test]
    fn test_analyze_structure_truncates_at_max_rows() {
        let f = write_temp_csv("a\n1\n2\n3\n");
        let report = analyze_structure(f.path(), Some(2)).unwrap();

        assert_eq!(report.row_count.count, 3);
        assert_eq!(report.rows_sampled, 2);
        assert!(!report.source_exhausted);
        assert!(report.truncated);
        assert_eq!(report.truncation_reason.as_deref(), Some("max_rows(2)"));
        assert!(
            report
                .warnings
                .iter()
                .any(|w| w == "structure_sample_truncated")
        );
    }

    #[test]
    fn test_analyze_structure_missing_file() {
        let err = analyze_structure("does_not_exist.csv", Some(10)).unwrap_err();
        assert!(matches!(err, DataProfilerError::FileNotFound { .. }));
    }

    /// The schema path reads the profiler's own type map, so the two cannot
    /// name a column's type differently (#693). `None` is the profiler's "only
    /// the values say", and is what sends a text column to the value sample.
    #[cfg(feature = "parquet")]
    #[test]
    fn test_arrow_type_mapping() {
        use arrow::datatypes::DataType as AT;

        let mapped = |arrow_type: &AT| data_type_from_arrow_type(&logical_arrow_type(arrow_type));

        assert_eq!(mapped(&AT::Int32), Some(DataType::Integer));
        assert_eq!(mapped(&AT::UInt64), Some(DataType::Integer));
        assert_eq!(mapped(&AT::Float64), Some(DataType::Float));
        assert_eq!(mapped(&AT::Decimal32(9, 0)), Some(DataType::Float));
        assert_eq!(mapped(&AT::Decimal64(18, 2)), Some(DataType::Float));
        assert_eq!(mapped(&AT::Decimal128(10, 2)), Some(DataType::Float));
        assert_eq!(mapped(&AT::Date32), Some(DataType::Date));
        assert_eq!(
            mapped(&AT::Timestamp(
                arrow::datatypes::TimeUnit::Millisecond,
                None
            )),
            Some(DataType::Date)
        );
        assert_eq!(mapped(&AT::Boolean), Some(DataType::Boolean));

        // A dictionary is an encoding, not a type: the values it compresses
        // decide, exactly as they do for the plain column.
        assert_eq!(
            mapped(&AT::Dictionary(Box::new(AT::Int8), Box::new(AT::Int64))),
            Some(DataType::Integer)
        );

        // Text: no answer from the type, and the one case worth reading rows
        // for.
        assert_eq!(mapped(&AT::Utf8), None);
        assert_eq!(mapped(&AT::LargeUtf8), None);
        assert!(sampling_can_decide_type(&logical_arrow_type(&AT::Utf8)));
        assert!(sampling_can_decide_type(&logical_arrow_type(&AT::Utf8View)));

        // No answer from the type either, but the rendering is not the value,
        // so a sample would type the rendering. Left to #637 and #645.
        assert_eq!(mapped(&AT::Binary), None);
        assert!(!sampling_can_decide_type(&logical_arrow_type(&AT::Binary)));
    }

    #[cfg(feature = "parquet")]
    #[test]
    fn test_analyze_structure_parquet_metadata() {
        use arrow::array::{Int32Array, StringArray};
        use arrow::datatypes::{DataType as ArrowDT, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Schema::new(vec![
            Field::new("id", ArrowDT::Int32, false),
            Field::new("label", ArrowDT::Utf8, false),
        ]);

        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![
                std::sync::Arc::new(Int32Array::from(vec![1, 2])),
                std::sync::Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let mut f = NamedTempFile::with_suffix(".parquet").unwrap();
        {
            let mut writer = ArrowWriter::try_new(&mut f, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        // max_rows(1) against two rows: the text column is typed from the
        // first row only, so the pass is truncated and says so.
        let report = analyze_structure(f.path(), Some(1)).unwrap();
        assert_eq!(report.format, FileFormat::Parquet);
        assert_eq!(report.row_count.count, 2);
        assert_eq!(report.rows_sampled, 1);
        assert!(!report.source_exhausted);
        assert!(report.truncated);
        assert_eq!(report.truncation_reason.as_deref(), Some("max_rows(1)"));
        assert_eq!(report.columns.len(), 2);
        // Provenance is per column: the encoding types `id`, the value sample
        // types `label`.
        let provenance: Vec<_> = report
            .columns
            .iter()
            .map(|col| (col.name.as_str(), col.provenance.as_str()))
            .collect();
        assert_eq!(provenance, vec![("id", "metadata"), ("label", "sample")]);

        // The counters describe the whole file even though the type sample was
        // truncated to one row: they come from the footer, which counts every
        // row group (#700).
        for column in &report.columns {
            assert_eq!(column.total_count, Some(2), "{}", column.name);
            assert_eq!(column.null_count, Some(0), "{}", column.name);
            assert_eq!(column.null_ratio, Some(0.0), "{}", column.name);
            // No whole-file source for a distinct count, so none is claimed.
            assert_eq!(column.unique_count, None, "{}", column.name);
            assert_eq!(column.distinct_count_approximate, None, "{}", column.name);
        }
    }

    /// A file whose columns are all typed by their encoding keeps the
    /// metadata-only fast path: nothing to re-infer, so nothing is read (#693).
    #[cfg(feature = "parquet")]
    #[test]
    fn test_parquet_without_text_columns_reads_no_rows() {
        use arrow::array::{Float64Array, Int32Array};
        use arrow::datatypes::{DataType as ArrowDT, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Schema::new(vec![
            Field::new("id", ArrowDT::Int32, false),
            Field::new("score", ArrowDT::Float64, false),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![
                std::sync::Arc::new(Int32Array::from(vec![1, 2])),
                std::sync::Arc::new(Float64Array::from(vec![1.5, 2.5])),
            ],
        )
        .unwrap();

        let mut f = NamedTempFile::with_suffix(".parquet").unwrap();
        {
            let mut writer = ArrowWriter::try_new(&mut f, batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let schema = infer_schema(f.path()).unwrap();
        assert_eq!(schema.rows_sampled, 0);
        assert!(schema.schema_stable);

        let report = analyze_structure(f.path(), Some(1)).unwrap();
        assert_eq!(report.rows_sampled, 0);
        assert!(report.source_exhausted);
        assert!(!report.truncated);
        assert!(
            report
                .columns
                .iter()
                .all(|col| col.provenance == "metadata")
        );
    }
}

#[cfg(all(test, feature = "async-streaming"))]
mod async_tests {
    use super::*;
    use dataprof_core::{DataType, FileFormat};
    use dataprof_runtime::{AsyncSourceInfo, BytesSource};

    fn csv_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test-csv", FileFormat::Csv).size_hint(Some(data.len() as u64)),
        )
    }

    fn jsonl_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test-jsonl", FileFormat::Jsonl)
                .size_hint(Some(data.len() as u64)),
        )
    }

    fn json_source(data: &'static [u8]) -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(data),
            AsyncSourceInfo::new("test-json", FileFormat::Json).size_hint(Some(data.len() as u64)),
        )
    }

    fn parquet_source() -> BytesSource {
        BytesSource::new(
            bytes::Bytes::from_static(b""),
            AsyncSourceInfo::new("test-parquet", FileFormat::Parquet),
        )
    }

    #[tokio::test]
    async fn test_infer_schema_stream_csv() {
        let source = csv_source(b"name,age,salary\nAlice,30,50000.5\nBob,25,60000.0\n");
        let result = infer_schema_stream(source).await.unwrap();

        assert_eq!(result.columns.len(), 3);
        assert_eq!(result.columns[0].name, "name");
        assert_eq!(result.columns[0].data_type, DataType::String);
        assert_eq!(result.columns[1].name, "age");
        assert_eq!(result.columns[1].data_type, DataType::Integer);
        assert_eq!(result.columns[2].name, "salary");
        assert_eq!(result.columns[2].data_type, DataType::Float);
        assert!(result.rows_sampled > 0);
        assert!(result.schema_stable); // small data — all rows consumed
    }

    #[tokio::test]
    async fn test_infer_schema_stream_header_only_csv_preserves_declared_columns() {
        let source = csv_source(b"name,age\n");
        let result = infer_schema_stream(source).await.unwrap();

        assert_eq!(result.rows_sampled, 0);
        assert!(result.schema_stable);
        assert_eq!(
            result
                .columns
                .iter()
                .map(|column| (column.name.as_str(), column.data_type.clone()))
                .collect::<Vec<_>>(),
            vec![("name", DataType::String), ("age", DataType::String),]
        );
    }

    #[tokio::test]
    async fn test_infer_schema_stream_jsonl() {
        let source =
            jsonl_source(b"{\"name\":\"Alice\",\"age\":30}\n{\"name\":\"Bob\",\"age\":25}\n");
        let result = infer_schema_stream(source).await.unwrap();

        assert_eq!(result.columns.len(), 2);
        // Source field order, not alphabetical.
        assert_eq!(result.columns[0].name, "name");
        assert_eq!(result.columns[1].name, "age");
    }

    #[tokio::test]
    async fn test_infer_schema_stream_json_array() {
        let source = json_source(b"[{\"x\":1,\"y\":\"hello\"},{\"x\":2,\"y\":\"world\"}]");
        let result = infer_schema_stream(source).await.unwrap();

        assert_eq!(result.columns.len(), 2);
        assert_eq!(result.columns[0].name, "x");
        assert_eq!(result.columns[1].name, "y");
    }

    #[tokio::test]
    async fn test_infer_schema_stream_parquet_rejected() {
        let source = parquet_source();
        let result = infer_schema_stream(source).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("random access"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_quick_row_count_stream_csv() {
        let source = csv_source(b"a,b\n1,2\n3,4\n5,6\n");
        let result = quick_row_count_stream(source).await.unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::StreamFullScan);
    }

    #[tokio::test]
    async fn test_quick_row_count_stream_detects_the_delimiter() {
        // The stream counter read every CSV as comma, so a quoted newline
        // after `;` split a record, and a header past 4 KB made no difference
        // to it. It now agrees with the file counter.
        let mut data = format!("{};v\n", "h".repeat(4094)).into_bytes();
        data.extend_from_slice(b"1;\"a\nb\"\n2;z\n");
        let source = BytesSource::new(
            bytes::Bytes::from(data.clone()),
            AsyncSourceInfo::new("test-csv", FileFormat::Csv),
        );
        let streamed = quick_row_count_stream(source).await.unwrap();
        let mut file = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
        std::io::Write::write_all(&mut file, &data).unwrap();
        std::io::Write::flush(&mut file).unwrap();
        let counted = quick_row_count(file.path()).unwrap();
        assert_eq!((streamed.count, counted.count), (2, 2));
    }

    #[tokio::test]
    async fn test_quick_row_count_stream_jsonl() {
        let source = jsonl_source(b"{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n");
        let result = quick_row_count_stream(source).await.unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::StreamFullScan);
    }

    #[tokio::test]
    async fn test_quick_row_count_stream_json_array() {
        let source = json_source(b"[{\"a\":1},{\"a\":2},{\"a\":3}]");
        let result = quick_row_count_stream(source).await.unwrap();

        assert_eq!(result.count, 3);
        assert!(result.exact);
        assert_eq!(result.method, CountMethod::StreamFullScan);
    }

    #[tokio::test]
    async fn test_quick_row_count_stream_parquet_rejected() {
        let source = parquet_source();
        let result = quick_row_count_stream(source).await;
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("random access"), "unexpected error: {err}");
    }
}

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
