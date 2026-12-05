use crate::{classification::DataType, source::FileFormat};

/// Result of fast schema inference — column names paired with inferred data types.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SchemaResult {
    /// Columns with their inferred types, in source order: CSV/Parquet follow
    /// the header/schema, JSON/JSONL follow the first record's field order with
    /// later-only fields appended in first-seen order.
    pub columns: Vec<ColumnSchema>,
    /// How many rows were sampled to infer the schema. 0 when nothing had to
    /// be read: a Parquet file whose every column is typed by its encoding
    /// is answered from the metadata alone.
    pub rows_sampled: usize,
    /// Time taken for inference in milliseconds.
    pub inference_time_ms: u128,
    /// `true` when the entire file was consumed or the schema was read from
    /// metadata alone; `false` when inference stopped at the sample-size cap
    /// and the schema may not have fully stabilized.
    pub schema_stable: bool,
}

/// A single column's name and inferred data type.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub data_type: DataType,
}

/// Lightweight structural summary for a file.
///
/// This intentionally sits between `quick_row_count()` / `infer_schema()` and a
/// full profile: it reports shape and sampled per-column counters, not quality
/// scores, pattern detection, recommendations, or raw values.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StructureReport {
    /// Source identifier, currently the file path passed by the caller.
    pub source: String,
    /// Detected or explicitly provided file format.
    pub format: FileFormat,
    /// Exact or estimated row count for the source.
    pub row_count: RowCountEstimate,
    /// Number of rows consumed for the structural column summaries.
    pub rows_sampled: usize,
    /// True when the structural pass consumed the whole source.
    pub source_exhausted: bool,
    /// True when the structural pass stopped at the row sample cap.
    pub truncated: bool,
    /// Human-readable reason for truncation, if any.
    pub truncation_reason: Option<String>,
    /// CSV delimiter used for parsing, when applicable.
    pub delimiter: Option<String>,
    /// Per-column structural summaries.
    pub columns: Vec<StructureColumnSummary>,
    /// Non-fatal caveats, such as estimated row counts.
    pub warnings: Vec<String>,
}

/// Sample-derived or metadata-derived structural summary for one column.
///
/// The counters and the type answer to different sources, and `provenance`
/// names the one that decided the *type*. A counter is present only when it
/// describes the whole source: for CSV/JSON/JSONL that is the bounded
/// structural sample, disclosed by `rows_sampled` and `truncated`; for Parquet
/// the counts come from the file footer and cover every row, so they hold even
/// when the type sample was truncated. `None` keeps its usual meaning — not
/// analyzed — and is what a counter reports rather than a partial number
/// (#700).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StructureColumnSummary {
    pub name: String,
    pub data_type: DataType,
    pub total_count: Option<usize>,
    pub null_count: Option<usize>,
    pub null_ratio: Option<f64>,
    pub unique_count: Option<usize>,
    /// Distinct values as a fraction of the column's non-null values
    /// (`unique_count / (total_count - null_count)`), or `None` when distinct
    /// values were not counted or the column has no non-null values.
    pub uniqueness_ratio: Option<f64>,
    pub distinct_count_approximate: Option<bool>,
    /// Which source governs this column's type: `"metadata"` when the declared
    /// schema decided it, `"sample"` when only the column's values can. It
    /// names the source, not the read — a `"sample"` column is one the metadata
    /// could not type, whether or not the caller's row budget allowed any row
    /// to be read for it. `rows_sampled` and `truncated` report the read.
    ///
    /// CSV/JSON/JSONL are always `"sample"`; a Parquet file carries both, since
    /// only its text columns need values to be typed (#693).
    pub provenance: String,
}

/// Result of a quick row count operation.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RowCountEstimate {
    /// The estimated or exact row count.
    pub count: u64,
    /// Whether the count is exact or an estimate.
    pub exact: bool,
    /// How the count was obtained.
    pub method: CountMethod,
    /// Time taken in milliseconds.
    pub count_time_ms: u128,
    /// Approximate 1-sigma relative standard error of the estimate, expressed
    /// as a fraction of `count` (e.g. `0.02` ≈ ±2%). Populated only for
    /// sampled estimates where a variance across sampling windows is available;
    /// `None` for exact counts and when it cannot be estimated.
    #[serde(default)]
    pub relative_error: Option<f64>,
}

/// Method used to obtain the row count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CountMethod {
    /// Read from Parquet file footer metadata (exact, zero row reading).
    ParquetMetadata,
    /// Full scan of the file (exact).
    FullScan,
    /// Sample-based estimation (approximate).
    Sampling,
    /// Full scan of a streaming source (no file metadata available).
    StreamFullScan,
}
