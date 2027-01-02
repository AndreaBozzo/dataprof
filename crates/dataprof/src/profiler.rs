#[cfg(feature = "arrow")]
mod batches;

use std::io::{Cursor, Read};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dataprof_core::{
    AnalysisOptions, CsvSourceMetadata, DataProfilerError, DataSource, FileFormat, Locale,
    MetricPack, ProgressEvent, ProgressSink, QualityDimension, SemanticHints, StopCondition,
};
#[cfg(feature = "arrow")]
use dataprof_csv::CsvTextReader;
use dataprof_csv::{CsvEncoding, validate_csv_syntax};
use dataprof_runtime::{ProfileReport, QualityPolicy, SourceIdentity};

#[cfg(feature = "arrow")]
#[doc(hidden)]
pub use batches::{BatchInput, BatchMarkers, BatchSource, BatchStage, SourceBatch};

/// The formats this build reads, for the unsupported-format error: Parquet
/// only when the `parquet` feature is compiled in.
const SUPPORTED_FORMATS: &str = if cfg!(feature = "parquet") {
    "CSV, JSON, JSONL, Parquet"
} else {
    "CSV, JSON, JSONL"
};

/// Plain-data configuration for a profiler
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ProfilerConfig {
    pub null_values: dataprof_core::NullValues,
    pub memory_limit_mb: Option<usize>,
    pub format_override: Option<FileFormat>,
    pub stop_condition: StopCondition,
    pub progress_interval: Duration,
    /// Custom CSV delimiter (None = auto-detect).
    pub csv_delimiter: Option<u8>,
    /// Allow ragged CSV rows (None = use parser default).
    pub csv_flexible: Option<bool>,
    /// Physical lines to skip before the CSV header (None = none).
    pub csv_skip_lines: Option<u64>,
    /// Explicit CSV encoding. When unset, use UTF-8.
    pub csv_encoding: Option<CsvEncoding>,
    /// How JSON/JSONL malformed records are handled (default: skip and count).
    pub json_error_policy: dataprof_json::JsonErrorPolicy,
    /// Which quality dimensions to compute. `None` = all (default).
    pub quality_dimensions: Option<Vec<QualityDimension>>,
    /// Which metric packs to compute. `None` = all (default).
    /// Controls whether statistics, patterns, and quality are included.
    pub metric_packs: Option<Vec<MetricPack>>,
    /// Columns to profile. `None` = all columns (default). Any explicit
    /// selection withholds row-level completeness and uniqueness because those
    /// dimensions cannot retain their whole-record meaning after projection.
    pub columns: Option<Vec<String>>,
    /// Locale for pattern detection (e.g. [`Locale::It`]).
    /// When set, locale-matching patterns get a confidence boost and non-matching
    /// locale patterns are suppressed (unless they have a very high match rate).
    /// `None` = no locale preference (default).
    ///
    /// Applies everywhere patterns are detected: every file format (CSV,
    /// JSON/JSONL, Parquet), and DataFrame and Arrow sources.
    /// A locale ranks the same patterns whichever path read the data.
    pub locale: Option<Locale>,
    /// The date timeliness measures against. `None` (the default) reads
    /// today's UTC date when the run starts, so an unchanged source's
    /// timeliness score moves as the calendar does; a fixed date makes it
    /// reproducible. The report records which one it used, under
    /// `quality.timeliness.clock`.
    pub reference_date: Option<chrono::NaiveDate>,
    /// Distinct rows counted exactly for `duplicate_rows` before the count
    /// becomes an estimate. `None` (the default) keeps one million. See
    /// [`Profiler::duplicate_rows_exact_limit`].
    pub duplicate_rows_exact_limit: Option<usize>,
    /// Threads one scan may use. See [`Profiler::threads`].
    pub threads: Option<usize>,
    /// Explicit distinct-count limits by column name.
    pub unique_count_exact_limits: std::collections::BTreeMap<String, usize>,
    /// Exact value-counts caps by column name (#1067).
    pub value_counts: std::collections::BTreeMap<String, usize>,
    pub value_bounds: std::collections::BTreeMap<String, crate::ValueBounds>,
    pub group_value_bounds: std::collections::BTreeMap<String, crate::ValueBounds>,
    /// Column name to group the profile by (#1154).
    pub group_by: Option<String>,
    /// Maximum distinct groups retained when `group_by` is set (default 64, 1..=1024).
    pub group_limit: Option<usize>,
    /// Requested groups of key columns.
    pub unique_keys: Vec<Vec<String>>,
    /// Maximum distinct keys retained per group.
    pub unique_keys_exact_limit: Option<usize>,
    /// Columns excluded from whole-row measures (`duplicate_rows` and
    /// `row_fingerprint`, #1661, #1710).
    pub row_ignore_columns: Vec<String>,
    /// Columns whose numeric values are expected to be non-negative.
    pub positive_columns: Vec<String>,
    /// Columns that should be treated as semantic identifiers, not measures.
    pub identifier_columns: Vec<String>,
    /// Columns whose values should contribute to timeliness quality metrics.
    pub temporal_columns: Vec<String>,
    /// Start/end column pairs timeliness compares as given.
    pub temporal_pairs: Vec<(String, String)>,
    /// Whether to compute the SHA-256 content digest of local files.
    /// `None` uses the format default (enabled for CSV/JSON/JSONL, opt-in for Parquet).
    pub content_digest: Option<bool>,
    /// Caller-supplied version of the source, recorded verbatim under
    /// `source_identity.version`.
    pub source_version: Option<String>,
}

impl Default for ProfilerConfig {
    fn default() -> Self {
        Self {
            memory_limit_mb: None,
            format_override: None,
            stop_condition: StopCondition::Never,
            progress_interval: Duration::from_millis(500),
            null_values: Default::default(),
            csv_delimiter: None,
            csv_flexible: None,
            csv_skip_lines: None,
            csv_encoding: None,
            json_error_policy: dataprof_json::JsonErrorPolicy::default(),
            quality_dimensions: None,
            metric_packs: None,
            columns: None,
            locale: None,
            reference_date: None,
            duplicate_rows_exact_limit: None,
            threads: None,
            unique_count_exact_limits: std::collections::BTreeMap::new(),
            value_counts: std::collections::BTreeMap::new(),
            value_bounds: std::collections::BTreeMap::new(),
            group_value_bounds: std::collections::BTreeMap::new(),
            group_by: None,
            group_limit: None,
            unique_keys: Vec::new(),
            unique_keys_exact_limit: None,
            row_ignore_columns: Vec::new(),
            positive_columns: Vec::new(),
            identifier_columns: Vec::new(),
            temporal_columns: Vec::new(),
            temporal_pairs: Vec::new(),
            content_digest: None,
            source_version: None,
        }
    }
}

/// Unified profiler with builder pattern
///
/// This is the primary entry point for data profiling. CSV files run on the
/// columnar engine, the one synchronous CSV engine since 0.16.
///
/// # Examples
///
/// ```no_run
/// use dataprof::Profiler;
///
/// let report = Profiler::new().analyze_file("data.csv").unwrap();
/// ```
///
/// # Removed in 0.16
///
/// The incremental engine and the options only it applied are gone, and
/// calling them no longer compiles. Use [`Profiler::stop_when`] with
/// `StopCondition::MaxRows` for a preview in place of a sampling strategy.
///
/// ```compile_fail,E0599
/// // `engine` was removed: the columnar engine is the only CSV engine.
/// use dataprof::Profiler;
/// let _ = Profiler::new().engine("columnar");
/// ```
///
/// ```compile_fail,E0599
/// // `sampling` was removed: every strategy read the whole file. Use
/// // `stop_when(StopCondition::MaxRows(n))` for a preview.
/// use dataprof::Profiler;
/// let _ = Profiler::new().sampling(10);
/// ```
///
/// ```compile_fail,E0599
/// // `chunk_size` was removed: it only chose the incremental engine's reads.
/// use dataprof::Profiler;
/// let _ = Profiler::new().chunk_size(1024);
/// ```
///
/// ```compile_fail,E0599
/// // `StopCondition::SchemaStable` was removed with the engine that read it.
/// let _ = dataprof::StopCondition::SchemaStable { consecutive_stable_rows: 1 };
/// ```
pub struct Profiler {
    config: ProfilerConfig,
    optional_unique_count_exact_limits: std::collections::BTreeMap<String, usize>,
    progress_sink: ProgressSink,
}

impl Profiler {
    /// Create a new profiler with default settings
    pub fn new() -> Self {
        Self {
            config: ProfilerConfig::default(),
            optional_unique_count_exact_limits: std::collections::BTreeMap::new(),
            progress_sink: ProgressSink::None,
        }
    }

    /// Create a profiler from an existing configuration
    pub fn with_config(config: ProfilerConfig) -> Self {
        Self {
            config,
            optional_unique_count_exact_limits: std::collections::BTreeMap::new(),
            progress_sink: ProgressSink::None,
        }
    }

    /// Set the memory limit in megabytes, which bounds the state the columnar
    /// engine keeps per column. It does not drop rows.
    pub fn memory_limit_mb(mut self, mb: usize) -> Self {
        self.config.memory_limit_mb = Some(mb);
        self
    }

    /// Set a stop condition for early termination.
    ///
    /// Row and byte limits ([`StopCondition::MaxRows`], [`StopCondition::MaxBytes`]
    /// and `Any` or `All` over them) are evaluated for CSV sources by the
    /// columnar engine after each batch of rows: a byte limit can overshoot by
    /// one batch.
    ///
    /// The JSON/Parquet parsers cannot evaluate a byte limit per chunk, so they
    /// honour a plain row limit ([`StopCondition::MaxRows`]) and reject a byte
    /// limit with [`DataProfilerError::InvalidConfiguration`] rather than
    /// silently scanning the whole source.
    pub fn stop_when(mut self, condition: StopCondition) -> Self {
        self.config.stop_condition = condition;
        self
    }

    /// Override automatic format detection.
    ///
    /// By default the format is inferred from the file extension. Use this method
    /// when the extension is missing or misleading (e.g. a CSV file named `.dat`).
    pub fn format(mut self, format: FileFormat) -> Self {
        self.config.format_override = Some(format);
        self
    }

    /// Set a custom CSV delimiter (single byte). None = auto-detect.
    pub fn csv_delimiter(mut self, delimiter: u8) -> Self {
        self.config.csv_delimiter = Some(delimiter);
        self
    }

    /// Set whether to allow ragged CSV rows. None = use parser default.
    pub fn csv_flexible(mut self, flexible: bool) -> Self {
        self.config.csv_flexible = Some(flexible);
        self
    }

    /// Skip this many physical lines before the CSV header, for an export that
    /// writes a title, a timestamp or a licence note above it.
    ///
    /// A line ends at LF, CRLF or a lone CR, and blank lines count. Delimiter
    /// detection and strict parsing do not see the skipped lines. The report
    /// records the number in its CSV metadata, and its content digest and size
    /// still describe the whole source. Input that is not CSV is refused.
    pub fn csv_skip_lines(mut self, lines: u64) -> Self {
        self.config.csv_skip_lines = Some(lines);
        self
    }

    /// Decode CSV with an explicit encoding and record it on the report.
    pub fn csv_encoding(mut self, encoding: CsvEncoding) -> Self {
        self.config.csv_encoding = Some(encoding);
        self
    }

    /// Set how malformed JSON/JSONL records are handled.
    ///
    /// Default is [`JsonErrorPolicy::Skip`](dataprof_json::JsonErrorPolicy::Skip):
    /// malformed records are skipped and counted in `execution.error_count`.
    /// [`JsonErrorPolicy::Strict`](dataprof_json::JsonErrorPolicy::Strict) aborts
    /// on the first malformed record.
    pub fn json_error_policy(mut self, policy: dataprof_json::JsonErrorPolicy) -> Self {
        self.config.json_error_policy = policy;
        self
    }

    /// Select which ISO 25012 quality dimensions to compute.
    ///
    /// By default all dimensions are evaluated. Call this method with a subset
    /// to skip the rest — dimensions that are not requested will appear as
    /// `None` in the report.
    ///
    /// Passing an empty vector requests no dimension, which means quality is
    /// not analyzed at all: the report carries no quality metrics, exactly as
    /// if [`metric_packs`](Self::metric_packs) had omitted
    /// [`MetricPack::Quality`]. That is distinct from requesting dimensions and
    /// finding none assessable — that still reports quality, with nothing
    /// assessed.
    pub fn quality_dimensions(mut self, dims: Vec<QualityDimension>) -> Self {
        self.config.quality_dimensions = Some(dims);
        self
    }

    /// Select which metric packs to compute.
    ///
    /// Controls high-level categories: `Schema` (always included),
    /// `Statistics`, `Patterns`, `Quality`. `None` = all (default).
    pub fn metric_packs(mut self, packs: Vec<MetricPack>) -> Self {
        self.config.metric_packs = Some(packs);
        self
    }

    /// Select top-level columns to profile by name.
    ///
    /// Parquet applies the selection while decoding; CSV and JSON still read the
    /// whole record but only analyze and report the selected columns. Reports
    /// preserve source-schema order regardless of the order supplied here. A
    /// nested Parquet field is selected as one top-level column, including all
    /// of its leaves; dotted leaf paths are not report columns today. Any
    /// explicit selection withholds row-level completeness and uniqueness.
    pub fn columns(mut self, columns: Vec<String>) -> Self {
        self.config.columns = Some(columns);
        self
    }

    /// Set the locale for pattern detection.
    ///
    /// Locale-matching patterns get a confidence boost; non-matching locale
    /// patterns are suppressed unless they have a very high match rate.
    ///
    /// Parse a tag that came from a user or another language with
    /// [`Locale::parse_optional`], which normalises the common spellings and
    /// rejects the rest:
    ///
    /// ```
    /// use dataprof::{Locale, Profiler};
    ///
    /// let profiler = Profiler::new().locale(Locale::It);
    /// let from_user = Locale::parse_optional(Some("it-IT")).unwrap();
    /// assert_eq!(from_user, Some(Locale::It));
    /// # let _ = profiler;
    /// ```
    pub fn locale(mut self, locale: Locale) -> Self {
        self.config.locale = Some(locale);
        self
    }

    /// Fix the date timeliness measures against, so a score can be
    /// reproduced later on the same data.
    ///
    /// Without it timeliness reads today's UTC date when the run starts.
    ///
    /// ```
    /// use dataprof::{NaiveDate, Profiler};
    ///
    /// let date = NaiveDate::from_ymd_opt(2026, 10, 21).unwrap();
    /// let profiler = Profiler::new().reference_date(date);
    /// # let _ = profiler;
    /// ```
    pub fn reference_date(mut self, date: chrono::NaiveDate) -> Self {
        self.config.reference_date = Some(date);
        self
    }

    /// Count duplicate rows exactly up to `limit` distinct rows.
    ///
    /// Past one million distinct rows the duplicate-row count is an estimate
    /// by default. An estimate leaves `max_duplicate_rows` unevaluated under
    /// either scope. A raised limit keeps the count exact on a larger source,
    /// at 10 to 20 bytes per distinct row. The row tracker keeps that memory
    /// even past `memory_limit_mb`, so the verdict does not depend on the
    /// machine. The report records the limit under
    /// `quality.metrics.uniqueness.duplicate_rows_exact_limit`.
    ///
    /// The exact count compares 64-bit fingerprints of the rows, so two
    /// different rows read as one duplicate with probability about
    /// `n^2 / 2^65` over `n` distinct rows: 2e-5 at 27 million.
    ///
    /// ```
    /// use dataprof::Profiler;
    ///
    /// let profiler = Profiler::new().duplicate_rows_exact_limit(30_000_000);
    /// # let _ = profiler;
    /// ```
    pub fn duplicate_rows_exact_limit(mut self, limit: usize) -> Self {
        self.config.duplicate_rows_exact_limit = Some(limit);
        self
    }

    /// Limit the threads one scan of CSV, Parquet or Arrow data uses.
    ///
    /// By default a scan uses the processors available to the process, up to
    /// eight, and ends its threads when it returns. 1 keeps it on the calling
    /// thread. The report is the same whatever the count.
    ///
    /// ```
    /// use dataprof::Profiler;
    ///
    /// let profiler = Profiler::new().threads(2);
    /// # let _ = profiler;
    /// ```
    pub fn threads(mut self, threads: usize) -> Self {
        self.config.threads = Some(threads);
        self
    }

    /// Keep exact distinct counts for the named columns up to their limits.
    /// See [`AnalysisOptions::with_unique_count_exact_limits`].
    pub fn unique_count_exact_limits(
        mut self,
        limits: std::collections::BTreeMap<String, usize>,
    ) -> Self {
        self.config.unique_count_exact_limits = limits;
        self
    }

    /// Best-effort exact distinct limits applied only when a column is present
    /// and profiled, without overriding explicit limits or failing when absent.
    #[doc(hidden)]
    pub fn optional_unique_count_exact_limits(
        mut self,
        limits: std::collections::BTreeMap<String, usize>,
    ) -> Self {
        self.optional_unique_count_exact_limits = limits;
        self
    }

    /// Collect exact value counts for the named columns, each up to its cap
    /// (`1..=MAX_VALUE_COUNTS_LIMIT`) (#1067).
    pub fn value_counts(mut self, limits: std::collections::BTreeMap<String, usize>) -> Self {
        self.config.value_counts = limits;
        self
    }

    /// Count numeric values strictly outside each pair of inclusive bounds.
    pub fn value_bounds(
        mut self,
        bounds: std::collections::BTreeMap<String, crate::ValueBounds>,
    ) -> Self {
        self.config.value_bounds = bounds;
        self
    }

    pub fn value_bounds_from_policy(self, policy: &QualityPolicy) -> Self {
        self.value_bounds(policy.value_bounds_requirements())
            .group_value_bounds(policy.group_value_bounds_requirements())
    }

    /// Override the table bounds for columns checked separately in each group.
    pub fn group_value_bounds(
        mut self,
        bounds: std::collections::BTreeMap<String, crate::ValueBounds>,
    ) -> Self {
        self.config.group_value_bounds = bounds;
        self
    }

    /// Collect exact value counts for the named columns using the default cap
    /// (`DEFAULT_VALUE_COUNTS_LIMIT`, 64) (#1067).
    pub fn value_counts_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for column in columns {
            self.config
                .value_counts
                .entry(column.into())
                .or_insert(dataprof_core::DEFAULT_VALUE_COUNTS_LIMIT);
        }
        self
    }

    /// Add the value-counts requirements of a quality policy (`allowed_values`
    /// and `forbid_new_values`) to the profiling options.
    pub fn value_counts_from_policy(mut self, policy: &QualityPolicy) -> Self {
        for (column, needed) in policy.value_counts_requirements() {
            self.config
                .value_counts
                .entry(column)
                .and_modify(|existing| *existing = (*existing).max(needed))
                .or_insert(needed);
        }
        self
    }

    /// Profile one group per canonical value of `column` (#1154).
    ///
    /// Null values form their own group (`key: [null]`) and count towards
    /// [`Profiler::group_limit`] (default 64, 1 to 1,024).
    pub fn group_by(mut self, column: impl Into<String>) -> Self {
        self.config.group_by = Some(column.into());
        self
    }

    /// Maximum distinct groups retained when [`Profiler::group_by`] is set
    /// (`1..=MAX_GROUP_LIMIT`, default 64) (#1154).
    pub fn group_limit(mut self, limit: usize) -> Self {
        self.config.group_limit = Some(limit);
        self
    }

    /// Count repeats in the given ordered groups of key columns.
    pub fn unique_keys(mut self, keys: Vec<Vec<String>>) -> Self {
        self.config.unique_keys = keys;
        self
    }

    /// Add the key groups required by a quality policy to the profiling
    /// options. Evaluate the policy on the resulting report.
    pub fn unique_keys_from_policy(mut self, policy: &QualityPolicy) -> Self {
        self.config
            .unique_keys
            .extend(policy.unique_key_groups().map(<[String]>::to_vec));
        self
    }

    /// Retain this many distinct keys per group. The default is one million.
    pub fn unique_keys_exact_limit(mut self, limit: usize) -> Self {
        self.config.unique_keys_exact_limit = Some(limit);
        self
    }

    /// Leave the named columns out of every whole-row measure: duplicate row
    /// counting (`duplicate_rows`, its finding, `max_duplicate_rows`, and its
    /// part of the score) and the whole-row fingerprint used by
    /// `max_unchanged_days` (#1661, #1710).
    ///
    /// Ignored columns stay in the report and in every single-column, key, and
    /// record-completeness measure.
    pub fn row_ignore_columns(mut self, columns: Vec<String>) -> Self {
        self.config.row_ignore_columns = columns;
        self
    }

    /// Mark columns whose numeric values are expected to be non-negative.
    pub fn positive_columns(mut self, columns: Vec<String>) -> Self {
        self.config.positive_columns = columns;
        self
    }

    /// Mark numeric-looking columns that should be profiled as identifiers.
    pub fn identifier_columns(mut self, columns: Vec<String>) -> Self {
        self.config.identifier_columns = columns;
        self
    }

    /// Mark columns whose values should contribute to timeliness metrics.
    pub fn temporal_columns(mut self, columns: Vec<String>) -> Self {
        self.config.temporal_columns = columns;
        self
    }

    /// Declare start/end column pairs for timeliness to compare, such as
    /// `valid_from`/`valid_until`. Declared pairs are compared as given; the
    /// other temporal columns are still paired by name.
    pub fn temporal_pairs(mut self, pairs: Vec<(String, String)>) -> Self {
        self.config.temporal_pairs = pairs;
        self
    }

    /// Enable or disable SHA-256 content digest computation for local files,
    /// recorded under `source_identity.content_sha256`.
    ///
    /// For Parquet files this triggers a streaming whole-file SHA-256 read
    /// verified against file size and mtime before and after the read.
    pub fn content_digest(mut self, enabled: bool) -> Self {
        self.config.content_digest = Some(enabled);
        self
    }

    /// Record the caller's version of the source verbatim under
    /// `source_identity.version` (e.g. a snapshot ID, commit SHA, or load ID).
    ///
    /// Empty or whitespace-only values are rejected with
    /// [`DataProfilerError::InvalidConfiguration`] before any scan runs.
    pub fn source_version(mut self, version: impl Into<String>) -> Self {
        self.config.source_version = Some(version.into());
        self
    }

    /// Set the progress update interval (default: 500ms)
    pub fn progress_interval(mut self, interval: Duration) -> Self {
        self.config.progress_interval = interval;
        self
    }

    /// Set a progress sink for receiving structured progress events.
    ///
    /// Every run reports at least `Started` and `Finished`. Chunk events come
    /// from the columnar CSV engine, once per batch read. Other routes
    /// (JSON, Parquet) read without reporting, so they are bracketed by
    /// `Started` and `Finished` alone.
    pub fn progress_sink(mut self, sink: ProgressSink) -> Self {
        self.progress_sink = sink;
        self
    }

    /// Set a synchronous callback for progress events (convenience method).
    ///
    /// See [`progress_sink`](Self::progress_sink) for which events each route
    /// reports.
    pub fn on_progress<F>(mut self, callback: F) -> Self
    where
        F: Fn(ProgressEvent) + Send + Sync + 'static,
    {
        self.progress_sink = ProgressSink::Callback(Arc::new(callback));
        self
    }

    /// Set a source-wide or per-column null vocabulary.
    pub fn null_values(mut self, values: dataprof_core::NullValues) -> Self {
        self.config.null_values = values;
        self
    }

    /// Analyze a set of Parquet parts as one source in lexical filename order.
    #[cfg(feature = "parquet")]
    pub fn analyze_parquet_parts(
        &self,
        paths: &[std::path::PathBuf],
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        self.validate_dataset_options()?;
        self.profile_input(false, None, |options| {
            dataprof_parquet::analyze_parquet_parts(paths, &self.parquet_config_for_stop(), options)
        })
    }

    #[cfg(feature = "parquet")]
    fn validate_dataset_options(&self) -> Result<(), DataProfilerError> {
        if self
            .config
            .format_override
            .as_ref()
            .is_some_and(|format| *format != FileFormat::Parquet)
        {
            return Err(DataProfilerError::invalid_config(
                "A dataset requires Parquet format.",
                "Omit the format override or use parquet.",
            ));
        }
        self.validate_encoding_format(&FileFormat::Parquet)?;
        self.ensure_row_limit_only("the Parquet parser")
    }

    /// Analyze a file or a directory of Parquet parts and return a quality report
    pub fn analyze_file<P: AsRef<Path>>(
        &self,
        file_path: P,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        let path = file_path.as_ref();

        let metadata = std::fs::metadata(path);
        #[cfg(feature = "parquet")]
        if metadata.as_ref().is_ok_and(|m| m.is_dir()) {
            self.validate_dataset_options()?;
            return self.profile_input(false, None, |options| {
                dataprof_parquet::analyze_parquet_directory(
                    path,
                    &self.parquet_config_for_stop(),
                    options,
                )
            });
        }
        #[cfg(not(feature = "parquet"))]
        DataProfilerError::reject_directory(path, metadata.as_ref().ok())?;

        // Give missing files their path. Leave other errors and dangling links
        // to the reader, which reports the failure at the point of use.
        if metadata.is_err()
            && std::fs::symlink_metadata(path)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        {
            return Err(DataProfilerError::file_not_found(
                path.display().to_string(),
            ));
        }

        let format = self.resolve_format(path);
        self.validate_encoding_format(&format)?;
        // A binary file bound for a text reader fails here with what it is,
        // before every engine fails on it with parsing advice (#893).
        if !matches!(format, FileFormat::Parquet) {
            dataprof_core::binary_input::reject_binary_input_for_facade(
                path,
                self.config.format_override.as_ref(),
                cfg!(feature = "parquet"),
            )?;
        }
        // An extension no reader claims is refused rather than read as CSV:
        // the caller names the reader with `.format()` when the file is one.
        // A `.format()` that names no file reader (`Arrow`, which only an
        // Arrow C stream carries, or `Unknown`) is refused the same way, as
        // `analyze_bytes` refuses it (#891).
        match &format {
            FileFormat::Unknown(name) => {
                return Err(DataProfilerError::unsupported_format(
                    name,
                    SUPPORTED_FORMATS,
                ));
            }
            FileFormat::Arrow => {
                return Err(DataProfilerError::unsupported_format(
                    "arrow (only an Arrow C stream is read as Arrow)",
                    SUPPORTED_FORMATS,
                ));
            }
            _ => {}
        }
        let csv = format == FileFormat::Csv;
        self.profile_input(
            csv && cfg!(feature = "arrow"),
            metadata.ok().map(|m| m.len()),
            |options| {
                let result = self.run_file(path, format, options);
                if csv {
                    result.map_err(|err| {
                        map_csv_encoding_error(path, err, || {
                            // decode-audit: unknown -- this only enriches an
                            // error the caller already has, which is kept when
                            // the file cannot be reopened.
                            let file = std::fs::File::open(path).ok()?;
                            dataprof_csv::diagnose_reader_after(file, self.lines_to_skip())
                        })
                    })
                } else {
                    result
                }
            },
        )
    }

    /// Profile an owned buffer or a static byte slice with the file engines.
    /// The buffer stays in place, including when a CSV pass needs to rewind.
    /// Parquet requires the parquet feature. A nonempty JSON object whose values
    /// are all arrays declares columns on this route, even with a zero cap.
    pub fn analyze_bytes(
        &self,
        data: impl AsRef<[u8]> + Send + 'static,
        format: FileFormat,
        name: &str,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        self.validate_encoding_format(&format)?;
        let size = data.as_ref().len() as u64;
        if format != FileFormat::Parquet {
            dataprof_core::binary_input::reject_binary_bytes(
                data.as_ref(),
                name,
                &format,
                cfg!(feature = "parquet"),
            )?;
        }
        self.profile_input(
            format == FileFormat::Csv && cfg!(feature = "arrow"),
            Some(size),
            |options| match format {
                FileFormat::Parquet => {
                    #[cfg(feature = "parquet")]
                    {
                        self.ensure_row_limit_only("the Parquet parser")?;
                        dataprof_parquet::analyze_parquet_bytes_with_options(
                            bytes::Bytes::from_owner(data),
                            name,
                            &self.parquet_config_for_stop(),
                            options,
                        )
                    }
                    #[cfg(not(feature = "parquet"))]
                    Err(DataProfilerError::unsupported_format(
                        "parquet (enable the `parquet` feature)",
                        SUPPORTED_FORMATS,
                    ))
                }
                #[cfg(feature = "arrow")]
                FileFormat::Csv => {
                    let bytes = data.as_ref();
                    self.columnar_csv(Cursor::new(bytes), Path::new(name), options, |engine, _| {
                        engine.analyze_csv_bytes(bytes, name)
                    })
                    .map_err(|e| {
                        map_csv_encoding_error(Path::new(name), e, || {
                            dataprof_csv::diagnose_reader_after(bytes, self.lines_to_skip())
                        })
                    })
                }
                _ => {
                    #[cfg(not(feature = "arrow"))]
                    if format == FileFormat::Csv {
                        self.validate_row_csv()?;
                    }
                    let source = DataSource::Bytes {
                        name: name.into(),
                        format: format.clone(),
                        size_bytes: size,
                        csv_metadata: None,
                    };
                    self.run_reader(Cursor::new(data.as_ref()), format, source, options)
                }
            },
        )
    }

    /// Scan a known number of rows from named, owned columns. The decoder
    /// lends one cell at a time and can release the previous row's storage.
    #[doc(hidden)]
    pub fn analyze_rows<C>(
        &self,
        names: Vec<String>,
        mut columns: Vec<C>,
        rows: usize,
        cell: impl Fn(&mut C, usize) -> dataprof_core::ingested::IngestedCell<'_>,
        source: impl FnOnce(usize, usize) -> DataSource,
    ) -> Result<ProfileReport, DataProfilerError> {
        use dataprof_runtime::{
            StreamingColumnCollection,
            scan::{FinishedEvidence, Scan},
        };

        self.validate_source_version()?;
        self.ensure_row_limit_only("Python columns")?;
        self.profile_input(false, None, |options| {
            let started = std::time::Instant::now();
            let mut names = names;
            if let Some(indices) = options.column_indices(&names)? {
                let mut selected = indices.into_iter().peekable();
                (names, columns) = names
                    .into_iter()
                    .zip(columns)
                    .enumerate()
                    .filter_map(|(i, column)| selected.next_if_eq(&i).map(|_| column))
                    .unzip();
            }
            let mut scan = Scan::new(self.stop_max_rows());
            let count = scan.selection(rows).unwrap_or(rows);
            let mut collection = StreamingColumnCollection::from_options(options);
            collection.init_columns(&names);
            // Fieldless records are still rows: each one moves the row
            // fingerprint, as an empty JSONL record does (#1646).
            for row in 0..count {
                scan.row(
                    &mut collection,
                    &names,
                    columns.iter_mut().map(|c| cell(c, row)),
                );
            }
            drop(columns);
            let evidence = FinishedEvidence::new(
                collection.finish_with_options(options)?,
                options.include_quality(),
            );
            let execution = scan
                .execution(names.len(), started.elapsed().as_millis())
                .with_engine("columnar");
            Ok(evidence.report(source(scan.rows(), names.len()), execution, options, None))
        })
    }

    /// Profile CSV, JSON or JSONL from one forward pass over a reader.
    /// Memory holds the current record, the delimiter sample and profiling
    /// state. A JSON document that is one object is one record, read whole, and
    /// neither it nor a long line is bounded by a row cap: limit an untrusted
    /// source with [`Read::take`]. CSV encodings are decoded incrementally. For Parquet, CSV byte
    /// stops or the columnar memory budget, use [`Self::analyze_bytes`].
    pub fn analyze_reader(
        &self,
        reader: impl Read,
        format: FileFormat,
        name: &str,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        let unsupported = |option: &str| {
            DataProfilerError::invalid_config(
                &format!("analyze_reader cannot apply {option}"),
                "Use analyze_bytes for seekable input or remove the option.",
            )
        };
        if !matches!(
            format,
            FileFormat::Csv | FileFormat::Json | FileFormat::Jsonl
        ) {
            return Err(unsupported(&format!("format {format}")));
        }
        if !self.config.stop_condition.is_row_limit_only() {
            return Err(unsupported("stop_condition with MaxBytes"));
        }
        if self.config.memory_limit_mb.is_some() {
            return Err(unsupported("memory_limit_mb"));
        }
        if format != FileFormat::Csv {
            if self.config.csv_encoding.is_some() {
                return Err(unsupported("csv_encoding"));
            }
            if self.config.csv_delimiter.is_some() {
                return Err(unsupported("csv_delimiter"));
            }
            if self.config.csv_flexible.is_some() {
                return Err(unsupported("csv_flexible"));
            }
            if self.config.csv_skip_lines.is_some() {
                return Err(unsupported("csv_skip_lines"));
            }
        }
        self.validate_encoding_format(&format)?;
        let source = stream_source(name, format.clone());
        self.profile_input(false, None, |options| {
            self.run_reader(reader, format, source, options)
        })
    }

    fn run_reader(
        &self,
        reader: impl Read,
        format: FileFormat,
        source: DataSource,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        let start = std::time::Instant::now();
        match format {
            FileFormat::Json | FileFormat::Jsonl => {
                self.ensure_row_limit_only("the JSON parser")?;
                let allow_columns = source.is_bytes();
                dataprof_json::report_from_reader(
                    reader,
                    |_| source,
                    &self.json_config_for(format),
                    options,
                    allow_columns,
                    start,
                )
            }
            FileFormat::Csv => dataprof_csv::report_from_reader(
                reader,
                source,
                &self.csv_parser_config().max_rows(self.stop_max_rows()),
                options,
                self.config.csv_encoding,
                start,
            ),
            _ => Err(DataProfilerError::unsupported_format(
                &format.to_string(),
                SUPPORTED_FORMATS,
            )),
        }
    }

    fn profile_input<E: From<DataProfilerError>>(
        &self,
        engine_progress: bool,
        source_bytes: Option<u64>,
        run: impl FnOnce(&AnalysisOptions) -> Result<ProfileReport, E>,
    ) -> Result<ProfileReport, E> {
        let bracket = self.progress_sink.is_active() && !engine_progress;
        let started = std::time::Instant::now();
        if bracket {
            self.progress_sink.emit(ProgressEvent::Started {
                estimated_total_rows: None,
                estimated_total_bytes: source_bytes,
            });
        }

        let options = self.analysis_options();
        let report = run(&options)?;
        let report = if let Some(encoding) = self.config.csv_encoding {
            let metadata = report
                .data_source
                .csv_metadata()
                .cloned()
                .map(|metadata| metadata.with_encoding(Some(encoding)));
            with_csv_metadata(report, metadata)
        } else {
            report
        };
        let report = self.apply_source_version(report);
        self.validate_semantic_hints(&options, &report)?;
        if bracket {
            let execution = &report.execution;
            // These routes do not all record bytes read; a completed scan read
            // the whole file, and a truncated one without a count reports 0.
            // A dataset learns its size from the parts, so the report holds it.
            let source_bytes = source_bytes.or(match &report.data_source {
                DataSource::File { size_bytes, .. } => Some(*size_bytes),
                _ => None,
            });
            let total_bytes = execution
                .bytes_consumed
                .unwrap_or(if execution.source_exhausted {
                    source_bytes.unwrap_or(0)
                } else {
                    0
                });
            let event = ProgressEvent::Finished {
                total_rows: execution.rows_processed,
                total_bytes,
                elapsed: started.elapsed(),
                truncated: !execution.source_exhausted,
            };
            self.progress_sink.emit(event);
        }
        Ok(report)
    }

    /// Analyze a DataSource and return a quality report.
    ///
    /// Supports `DataSource::File` synchronously.
    pub fn analyze_source(&self, source: &DataSource) -> Result<ProfileReport, DataProfilerError> {
        match source {
            DataSource::File { path, .. } => self.analyze_file(Path::new(path)),
            _ => Err(DataProfilerError::UnsupportedDataSource {
                message: "Only File DataSource is supported.".to_string(),
            }),
        }
    }

    /// Detect file format from extension
    pub fn detect_format(file_path: &Path) -> FileFormat {
        dataprof_core::detect_format(file_path)
    }

    /// The format a path is read as: the `.format()` override, else what its
    /// extension says.
    fn resolve_format(&self, path: &Path) -> FileFormat {
        self.config
            .format_override
            .clone()
            .unwrap_or_else(|| Self::detect_format(path))
    }

    /// Build a `CsvParserConfig` from the profiler's CSV settings.
    fn csv_parser_config(&self) -> dataprof_csv::CsvParserConfig {
        let mut csv_config = dataprof_csv::CsvParserConfig::default()
            .with_content_digest(self.text_content_digest());
        if let Some(d) = self.config.csv_delimiter {
            csv_config = csv_config.with_delimiter(d);
        }
        if let Some(f) = self.config.csv_flexible {
            csv_config.flexible = f;
        }
        csv_config.skip_lines = self.lines_to_skip();
        csv_config
    }

    fn lines_to_skip(&self) -> u64 {
        self.config.csv_skip_lines.unwrap_or(0)
    }

    fn text_content_digest(&self) -> bool {
        self.config.content_digest.unwrap_or(true)
    }

    #[cfg(feature = "parquet")]
    fn parquet_content_digest(&self) -> bool {
        self.config.content_digest.unwrap_or(false)
    }

    fn validate_encoding_format(&self, format: &FileFormat) -> Result<(), DataProfilerError> {
        if self.config.csv_encoding.is_some() && *format != FileFormat::Csv {
            return Err(DataProfilerError::invalid_config(
                "The encoding option applies only to CSV input.",
                "Select CSV format or omit the encoding option.",
            ));
        }
        if self.config.csv_skip_lines.is_some() && *format != FileFormat::Csv {
            return Err(DataProfilerError::invalid_config(
                "The csv_skip_lines option applies only to CSV input.",
                "Select CSV format or omit the csv_skip_lines option.",
            ));
        }
        validate_csv_syntax(
            self.config.csv_encoding,
            self.config.csv_delimiter.unwrap_or(b','),
            b'"',
        )
    }

    fn validate_source_version(&self) -> Result<(), DataProfilerError> {
        self.config.null_values.validate()?;
        self.analysis_options().validate_value_counts_limits()?;
        self.analysis_options().validate_group_limit()?;
        if let Some(ref version) = self.config.source_version
            && version.trim().is_empty()
        {
            return Err(DataProfilerError::invalid_config(
                "source_version must not be empty: an empty version identifies no data.",
                "Pass a non-empty string identifying the source version, or omit source_version().",
            ));
        }
        Ok(())
    }

    fn apply_source_version(&self, mut report: ProfileReport) -> ProfileReport {
        if let Some(ref version) = self.config.source_version {
            report
                .source_identity
                .get_or_insert_with(SourceIdentity::default)
                .version = Some(version.clone());
        }
        report
    }

    /// Reject semantic hints that could not bind to the profiled data.
    ///
    /// Runs once a report exists so both checks use real schema and evidence:
    /// hint names must exist among the columns, and a hint proven inert over the
    /// full data (matched no value) is an error rather than a silent no-op.
    fn validate_semantic_hints(
        &self,
        options: &AnalysisOptions,
        report: &ProfileReport,
    ) -> Result<(), DataProfilerError> {
        let hints = options.semantic_hints();
        if hints.is_empty() {
            return Ok(());
        }
        hints.validate_quality_usage(options.include_quality())?;
        let names: Vec<&str> = report
            .column_profiles
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        hints.validate_names(&names)?;
        hints.validate_bindings(&report.semantic_hint_bindings)?;
        Ok(())
    }

    /// The caller's full analysis selection, as every parser and engine needs it.
    ///
    /// Built in one place and passed whole, so a path cannot pick up the
    /// dimensions and hints while quietly dropping the metric packs or the
    /// locale — which is exactly how JSON and Parquet came
    /// to compute work the caller had deselected. This is the only place that
    /// reads the analysis fields of [`ProfilerConfig`]: a new option added here
    /// reaches every parser and engine a `Profiler` entry point runs (#717).
    fn analysis_options(&self) -> AnalysisOptions {
        let hints = SemanticHints::new(
            self.config.positive_columns.clone(),
            self.config.identifier_columns.clone(),
        )
        .with_temporal_columns(self.config.temporal_columns.clone())
        .with_temporal_pairs(self.config.temporal_pairs.clone());
        AnalysisOptions::default()
            .with_null_values(self.config.null_values.clone())
            .with_columns(self.config.columns.clone())
            .with_metric_packs(self.config.metric_packs.clone())
            .with_quality_dimensions(self.config.quality_dimensions.clone())
            .with_locale(self.config.locale)
            .with_reference_date(self.config.reference_date)
            .with_duplicate_rows_exact_limit(self.config.duplicate_rows_exact_limit)
            .with_threads(self.config.threads)
            .with_unique_count_exact_limits(self.config.unique_count_exact_limits.clone())
            .with_optional_unique_count_exact_limits(
                self.optional_unique_count_exact_limits.clone(),
            )
            .with_value_counts(self.config.value_counts.clone())
            .with_value_bounds(self.config.value_bounds.clone())
            .with_group_value_bounds(self.config.group_value_bounds.clone())
            .with_group_by(self.config.group_by.clone())
            .with_group_limit(self.config.group_limit)
            .with_unique_keys(self.config.unique_keys.clone())
            .with_unique_keys_exact_limit(self.config.unique_keys_exact_limit)
            .with_row_ignore_columns(self.config.row_ignore_columns.clone())
            .with_semantic_hints(hints)
    }

    /// Reject a stop condition richer than a plain row limit.
    ///
    /// Row-oriented parsers (JSON, Parquet) can enforce a row cap but cannot
    /// evaluate a byte cap. Silently ignoring one would leave the report
    /// claiming `source_exhausted` with no truncation reason, which is
    /// indistinguishable from a complete profile and the wrong answer for a
    /// caller that asked to stop early.
    fn ensure_row_limit_only(&self, what: &str) -> Result<(), DataProfilerError> {
        if self.config.stop_condition.is_row_limit_only() {
            return Ok(());
        }
        Err(DataProfilerError::invalid_config(
            &format!(
                "{what} supports only row-limit stop conditions (max_rows), not the one supplied"
            ),
            "Use StopCondition::MaxRows, profile a CSV source, which also accepts \
             StopCondition::MaxBytes, or remove the stop condition.",
        ))
    }

    /// The row cap implied by the configured stop condition, if any.
    fn stop_max_rows(&self) -> Option<usize> {
        self.config.stop_condition.max_rows().map(|n| n as usize)
    }

    /// A JSON parser config for `format`, carrying the row cap and error policy.
    ///
    /// The grammar is passed explicitly rather than sniffed: a leading `{` opens
    /// both a JSON object document and a JSONL file, and only the caller — via
    /// the file extension or an explicit `.format()` — knows which it has.
    fn json_config_for(&self, format: FileFormat) -> dataprof_json::JsonParserConfig {
        let grammar = match format {
            FileFormat::Json => dataprof_json::JsonFormat::Json,
            _ => dataprof_json::JsonFormat::Jsonl,
        };
        self.json_config_for_stop().with_format(grammar)
    }

    /// A JSON parser config carrying the configured row cap and error policy,
    /// leaving the grammar to be detected.
    fn json_config_for_stop(&self) -> dataprof_json::JsonParserConfig {
        let config = dataprof_json::JsonParserConfig::default()
            .with_error_policy(self.config.json_error_policy)
            .with_content_digest(self.text_content_digest());
        match self.stop_max_rows() {
            Some(max) => config.with_max_rows(max),
            None => config,
        }
    }

    /// A Parquet config carrying the configured row cap, if any.
    #[cfg(feature = "parquet")]
    fn parquet_config_for_stop(&self) -> dataprof_parquet::ParquetConfig {
        let config = dataprof_parquet::ParquetConfig::default()
            .with_content_digest(self.parquet_content_digest());
        match self.stop_max_rows() {
            Some(max) => config.with_max_rows(max),
            None => config,
        }
    }

    /// Read a file with the reader its format needs.
    ///
    /// The one place a synchronous file request is dispatched (#717). Format
    /// dispatch happens here, not inside an engine, so an explicit `.format()`
    /// override is respected even when the extension would pick another
    /// parser.
    fn run_file(
        &self,
        file_path: &Path,
        format: FileFormat,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        match format {
            FileFormat::Json | FileFormat::Jsonl => {
                self.ensure_row_limit_only("the JSON parser")?;
                dataprof_json::analyze_json_file_with_options(
                    file_path,
                    &self.json_config_for(format),
                    options,
                )
            }
            FileFormat::Parquet => {
                #[cfg(feature = "parquet")]
                {
                    self.ensure_row_limit_only("the Parquet parser")?;
                    dataprof_parquet::analyze_parquet_with_options(
                        file_path,
                        &self.parquet_config_for_stop(),
                        options,
                    )
                }
                #[cfg(not(feature = "parquet"))]
                {
                    Err(DataProfilerError::unsupported_format(
                        "parquet (enable the `parquet` feature)",
                        SUPPORTED_FORMATS,
                    ))
                }
            }
            FileFormat::Csv => self.run_csv(file_path, options),
            // `analyze_file` refuses these before they get here.
            other => Err(DataProfilerError::unsupported_format(
                &other.to_string(),
                SUPPORTED_FORMATS,
            )),
        }
    }

    /// Profile a CSV file on the columnar engine.
    ///
    /// Without the `arrow` feature there is no columnar engine, and the file
    /// is read by the row reader of `dataprof-csv` instead. That reader cannot
    /// stop on a byte limit or decode an explicit encoding, and says so.
    fn run_csv(
        &self,
        file_path: &Path,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        #[cfg(feature = "arrow")]
        {
            // Open the path once and reuse that handle for delimiter
            // detection and every columnar pass (#1465).
            let file = std::fs::File::open(file_path)?;
            self.run_columnar_csv_opened_file(file, file_path, options)
        }
        #[cfg(not(feature = "arrow"))]
        {
            self.validate_row_csv()?;
            let csv_config = self.csv_parser_config().max_rows(self.stop_max_rows());
            dataprof_csv::analyze_csv_file_with_options(file_path, &csv_config, options)
        }
    }

    #[cfg(not(feature = "arrow"))]
    fn validate_row_csv(&self) -> Result<(), DataProfilerError> {
        self.ensure_row_limit_only("CSV profiling without the `arrow` feature")?;
        if self.config.csv_encoding.is_some() {
            return Err(DataProfilerError::invalid_config(
                "An explicit CSV encoding needs the `arrow` feature",
                "Enable the `arrow` feature, or omit the encoding option.",
            ));
        }
        Ok(())
    }

    /// Profile an already-opened CSV file on the columnar engine, detecting
    /// the delimiter (when not configured) from the same handle before passing
    /// it on (#1465). `file_path` is used only for display and error messages.
    #[cfg(feature = "arrow")]
    fn run_columnar_csv_opened_file(
        &self,
        file: std::fs::File,
        file_path: &Path,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        use std::io::Seek;
        (&file).rewind()?;
        self.columnar_csv(file, file_path, options, |engine, file| {
            engine.analyze_csv_opened_file(file, file_path)
        })
    }

    #[cfg(feature = "arrow")]
    fn columnar_csv<R: Read>(
        &self,
        mut reader: R,
        label: &Path,
        options: &AnalysisOptions,
        run: impl FnOnce(dataprof_parquet::ArrowProfiler, R) -> Result<ProfileReport, DataProfilerError>,
    ) -> Result<ProfileReport, DataProfilerError> {
        let (csv_config, csv_metadata) = match self.config.csv_delimiter {
            Some(delimiter) => (
                self.csv_parser_config(),
                CsvSourceMetadata::configured(delimiter),
            ),
            None => {
                let (reader, _) = dataprof_csv::prepare_csv(
                    &mut reader,
                    self.lines_to_skip(),
                    self.config.csv_encoding,
                    &label.to_string_lossy(),
                )?;
                let mut reader = CsvTextReader::new(reader, self.config.csv_encoding);
                let (detection, _) =
                    dataprof_csv::detect_delimiter_detailed_with_head(&mut reader)?;
                let delimiter = dataprof_csv::detection_byte(&detection);
                (
                    self.csv_parser_config().with_delimiter(delimiter),
                    CsvSourceMetadata::detected(detection),
                )
            }
        };
        let report = run(self.arrow_engine(options, csv_config), reader)?;
        let csv_metadata = csv_metadata.with_skip_lines(self.lines_to_skip());
        Ok(with_csv_metadata(report, Some(csv_metadata)))
    }

    /// The Arrow CSV engine, configured for this request.
    #[cfg(feature = "arrow")]
    fn arrow_engine(
        &self,
        options: &AnalysisOptions,
        csv_config: dataprof_csv::CsvParserConfig,
    ) -> dataprof_parquet::ArrowProfiler {
        // ArrowProfiler bounds its decode at the row cap the CSV config
        // carries, and evaluates the byte limits of the stop condition after
        // each batch.
        let profiler = dataprof_parquet::ArrowProfiler::new()
            .analysis_options(options.clone())
            .csv_config(csv_config.max_rows(self.stop_max_rows()))
            .csv_encoding(self.config.csv_encoding)
            .progress(self.progress_sink.clone(), self.config.progress_interval)
            .stop_condition(self.config.stop_condition.clone())
            .content_digest(self.text_content_digest());
        match self.config.memory_limit_mb {
            Some(mb) => profiler.memory_limit_mb(mb),
            None => profiler,
        }
    }
}

fn stream_source(name: &str, format: FileFormat) -> DataSource {
    DataSource::Stream {
        topic: name.into(),
        batch_id: String::new(),
        partition: None,
        consumer_group: None,
        source_system: None,
        format: Some(format),
        session_id: None,
        first_record_at: None,
        last_record_at: None,
        csv_metadata: None,
    }
}

/// Record how a CSV source was split into fields on the report an engine
/// returned. The engines read with the delimiter they were handed and do not
/// know whether it was detected.
fn with_csv_metadata(
    mut report: ProfileReport,
    metadata: Option<CsvSourceMetadata>,
) -> ProfileReport {
    if let Some(metadata) = metadata {
        report.data_source = report.data_source.with_csv_metadata(metadata);
    }
    report
}

impl Default for Profiler {
    fn default() -> Self {
        Self::new()
    }
}

/// True when the error stems from the input not being valid UTF-8.
///
/// The readers word it differently (`IoError: ... valid UTF-8`, Arrow's
/// `... invalid UTF-8 data`), so match the substring their messages share.
fn is_utf8_error(err: &DataProfilerError) -> bool {
    err.to_string().to_ascii_lowercase().contains("utf-8")
}

/// Turn a raw engine failure on non-UTF-8 input into one clear encoding
/// diagnostic. Non-encoding errors pass through untouched.
fn map_csv_encoding_error(
    file_path: &Path,
    err: DataProfilerError,
    diagnose: impl FnOnce() -> Option<dataprof_csv::EncodingDiagnostic>,
) -> DataProfilerError {
    // A BOM already identified an unsupported encoding on the opened source.
    // Only the single-byte guesses still benefit from sniffing the full sample.
    if matches!(&err, DataProfilerError::EncodingError { guess, .. } if guess.parse::<CsvEncoding>().is_err())
        || !is_utf8_error(&err)
    {
        return err;
    }
    match diagnose() {
        Some(diagnostic) => diagnostic.into_error(&file_path.to_string_lossy()),
        // The bytes turned out to be valid UTF-8 (fault beyond the sniff window,
        // or a mislabeled failure) — keep the original error rather than guess.
        None => err,
    }
}

/// One-liner API for quick profiling with intelligent engine selection.
///
/// Returns the report's [`quality_score`](ProfileReport::quality_score):
/// `None` when nothing was assessable, such as a header-only CSV. Absence of
/// evidence is not a zero, so a caller thresholding the score decides what an
/// unassessed file means.
pub fn quick_quality_check<P: AsRef<Path>>(file_path: P) -> Result<Option<f64>, DataProfilerError> {
    let profiler = Profiler::new();
    let report = profiler.analyze_file(file_path)?;
    Ok(report.quality_score())
}

/// One-liner API for quick profiling from a DataSource.
///
/// Returns `None` when nothing was assessable, as [`quick_quality_check`] does.
pub fn quick_quality_check_source(source: &DataSource) -> Result<Option<f64>, DataProfilerError> {
    let profiler = Profiler::new();
    let report = profiler.analyze_source(source)?;
    Ok(report.quality_score())
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use super::*;
    use dataprof_core::ColumnStats;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn columnar_facade_reads_only_the_opened_handle() -> Result<(), DataProfilerError> {
        let bytes_a = b"a_code;a_val\n1;10\n2;20\n";
        let bytes_b = b"b_x,b_y,b_z\n100,200,300\n400,500,600\n700,800,900\n";
        assert_ne!(bytes_a.len(), bytes_b.len());

        let mut file_a = NamedTempFile::new()?;
        file_a.write_all(bytes_a)?;
        file_a.flush()?;

        let mut file_b = NamedTempFile::new()?;
        file_b.write_all(bytes_b)?;
        file_b.flush()?;

        let cases = [
            ("detected_delimiter", None, Some(2usize)),
            ("configured_delimiter", Some(b';'), None),
        ];

        let mut wrong = Vec::new();
        for (name, configured_delimiter, expected_header_fields) in cases {
            let mut profiler = Profiler::new();
            if let Some(delim) = configured_delimiter {
                profiler = profiler.csv_delimiter(delim);
            }
            let options = profiler.analysis_options();
            let opened_a = std::fs::File::open(file_a.path())?;
            let report =
                match profiler.run_columnar_csv_opened_file(opened_a, file_b.path(), &options) {
                    Ok(report) => report,
                    Err(error) => {
                        wrong.push(format!("{name}: analyze failed: {error}"));
                        continue;
                    }
                };

            let columns: Vec<&str> = report
                .column_profiles
                .iter()
                .map(|c| c.name.as_str())
                .collect();
            if columns != ["a_code", "a_val"] {
                wrong.push(format!(
                    "{name}: columns got {columns:?}, want [\"a_code\", \"a_val\"]"
                ));
            }
            match report.column_profiles.iter().find(|c| c.name == "a_val") {
                Some(col) => match &col.stats {
                    ColumnStats::Numeric(stats) => {
                        if (stats.mean - 15.0).abs() > 1e-9 {
                            wrong.push(format!("{name}: a_val.mean got {}, want 15.0", stats.mean));
                        }
                    }
                    other => wrong.push(format!("{name}: a_val.stats got {other:?}")),
                },
                None => wrong.push(format!("{name}: missing column a_val")),
            }
            if report.execution.rows_processed != 2 {
                wrong.push(format!(
                    "{name}: rows_processed got {}, want 2",
                    report.execution.rows_processed
                ));
            }
            match &report.data_source {
                DataSource::File {
                    path,
                    size_bytes,
                    csv_metadata,
                    ..
                } => {
                    let want_path = file_b.path().display().to_string();
                    if *path != want_path {
                        wrong.push(format!("{name}: path got {path:?}, want {want_path:?}"));
                    }
                    if *size_bytes != bytes_a.len() as u64 {
                        wrong.push(format!(
                            "{name}: size_bytes got {size_bytes}, want {}",
                            bytes_a.len()
                        ));
                    }
                    match csv_metadata {
                        Some(meta) => {
                            if meta.delimiter != ";" {
                                wrong.push(format!(
                                    "{name}: csv_metadata.delimiter got {:?}, want \";\"",
                                    meta.delimiter
                                ));
                            }
                            let got_fields =
                                meta.delimiter_detection.as_ref().map(|d| d.header_fields);
                            if got_fields != expected_header_fields {
                                wrong.push(format!(
                                    "{name}: delimiter_detection.header_fields got {got_fields:?}, want {expected_header_fields:?}"
                                ));
                            }
                        }
                        None => wrong.push(format!("{name}: csv_metadata is None")),
                    }
                }
                other => wrong.push(format!("{name}: expected DataSource::File, got {other:?}")),
            }
        }

        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        Ok(())
    }
}
