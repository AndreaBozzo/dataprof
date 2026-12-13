use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dataprof_core::{
    AnalysisOptions, ChunkSize, CsvSourceMetadata, DataProfilerError, DataSource, FileFormat,
    Locale, MetricPack, ProgressEvent, ProgressSink, QualityDimension, RowCountEstimate,
    SamplingStrategy, SchemaResult, SemanticHints, StopCondition, StructureReport,
};
use dataprof_csv::{CsvEncoding, CsvTextReader, validate_csv_syntax};
#[cfg(feature = "database")]
use dataprof_db::DatabaseConfig;
use dataprof_engines::adaptive::AdaptiveProfiler;
use dataprof_partial as partial;
use dataprof_runtime::{ProfileReport, QualityPolicy, SourceIdentity};

/// Which engine to use for profiling
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum EngineType {
    /// Automatically select the best engine based on file characteristics (default)
    #[default]
    Auto,
    /// True streaming engine with bounded memory (online algorithms)
    Incremental,
    /// Arrow-based columnar engine for high-performance batch analysis
    Columnar,
}

/// Plain-data configuration for a profiler
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ProfilerConfig {
    pub null_values: dataprof_core::NullValues,
    pub engine: EngineType,
    pub chunk_size: ChunkSize,
    pub sampling: SamplingStrategy,
    pub memory_limit_mb: Option<usize>,
    pub format_override: Option<FileFormat>,
    pub stop_condition: StopCondition,
    pub progress_interval: Duration,
    /// Custom CSV delimiter (None = auto-detect).
    pub csv_delimiter: Option<u8>,
    /// Allow ragged CSV rows (None = use parser default).
    pub csv_flexible: Option<bool>,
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
    /// JSON/JSONL, Parquet), DataFrame and Arrow sources, the async streaming
    /// entry points, and database queries. A locale ranks the same patterns
    /// whichever path read the data.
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
    /// Explicit distinct-count limits by column name.
    pub unique_count_exact_limits: std::collections::BTreeMap<String, usize>,
    /// Requested groups of key columns.
    pub unique_keys: Vec<Vec<String>>,
    /// Maximum distinct keys retained per group.
    pub unique_keys_exact_limit: Option<usize>,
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
    /// Database connection configuration. Required for `analyze_query()`.
    #[cfg(feature = "database")]
    pub database_config: Option<DatabaseConfig>,
}

impl Default for ProfilerConfig {
    fn default() -> Self {
        Self {
            engine: EngineType::Auto,
            chunk_size: ChunkSize::Adaptive,
            sampling: SamplingStrategy::None,
            memory_limit_mb: None,
            format_override: None,
            stop_condition: StopCondition::Never,
            progress_interval: Duration::from_millis(500),
            null_values: Default::default(),
            csv_delimiter: None,
            csv_flexible: None,
            csv_encoding: None,
            json_error_policy: dataprof_json::JsonErrorPolicy::default(),
            quality_dimensions: None,
            metric_packs: None,
            columns: None,
            locale: None,
            reference_date: None,
            duplicate_rows_exact_limit: None,
            unique_count_exact_limits: std::collections::BTreeMap::new(),
            unique_keys: Vec::new(),
            unique_keys_exact_limit: None,
            positive_columns: Vec::new(),
            identifier_columns: Vec::new(),
            temporal_columns: Vec::new(),
            temporal_pairs: Vec::new(),
            content_digest: None,
            source_version: None,
            #[cfg(feature = "database")]
            database_config: None,
        }
    }
}

/// Unified profiler with builder pattern
///
/// This is the primary entry point for data profiling. It dispatches to the
/// appropriate internal engine based on the configured `EngineType`.
///
/// # Examples
///
/// ```no_run
/// use dataprof::{Profiler, EngineType};
///
/// // Simple usage with auto engine selection (recommended)
/// let report = Profiler::new().analyze_file("data.csv").unwrap();
///
/// // Explicit engine selection
/// let report = Profiler::new()
///     .engine(EngineType::Columnar)
///     .analyze_file("data.csv")
///     .unwrap();
/// ```
pub struct Profiler {
    config: ProfilerConfig,
    progress_sink: ProgressSink,
}

impl Profiler {
    /// Create a new profiler with default settings (Auto engine selection)
    pub fn new() -> Self {
        Self {
            config: ProfilerConfig::default(),
            progress_sink: ProgressSink::None,
        }
    }

    /// Create a profiler from an existing configuration
    pub fn with_config(config: ProfilerConfig) -> Self {
        Self {
            config,
            progress_sink: ProgressSink::None,
        }
    }

    /// Set the engine type
    pub fn engine(mut self, engine: EngineType) -> Self {
        self.config.engine = engine;
        self
    }

    /// Set the chunk size for streaming engines
    pub fn chunk_size(mut self, chunk_size: ChunkSize) -> Self {
        self.config.chunk_size = chunk_size;
        self
    }

    /// Set the sampling strategy
    pub fn sampling(mut self, strategy: SamplingStrategy) -> Self {
        self.config.sampling = strategy;
        self
    }

    /// Set the memory limit in megabytes (applies to Incremental and Columnar engines)
    pub fn memory_limit_mb(mut self, mb: usize) -> Self {
        self.config.memory_limit_mb = Some(mb);
        self
    }

    /// Set a stop condition for early termination.
    ///
    /// Fully evaluated for CSV sources by `EngineType::Auto` (which routes to the
    /// incremental engine) and `EngineType::Incremental`.
    #[cfg_attr(
        feature = "async-streaming",
        doc = "It is also fully evaluated by [`Profiler::profile_stream`]."
    )]
    ///
    /// The columnar engine and the JSON/Parquet parsers cannot evaluate a
    /// condition per chunk, so they honour a plain row limit
    /// ([`StopCondition::MaxRows`]) and reject richer conditions — byte caps,
    /// schema stability, confidence thresholds — with
    /// [`DataProfilerError::InvalidConfiguration`] rather than silently scanning
    /// the whole source.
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

    /// Set database connection configuration for `analyze_query()`.
    #[cfg(feature = "database")]
    pub fn database(mut self, config: DatabaseConfig) -> Self {
        self.config.database_config = Some(config);
        self
    }

    /// Convenience: set a database connection string with default config.
    #[cfg(feature = "database")]
    pub fn connection_string(mut self, conn: &str) -> Self {
        self.config.database_config = Some(DatabaseConfig {
            connection_string: conn.to_string(),
            ..Default::default()
        });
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

    /// Keep exact distinct counts for the named columns up to their limits.
    /// See [`AnalysisOptions::with_unique_count_exact_limits`].
    pub fn unique_count_exact_limits(
        mut self,
        limits: std::collections::BTreeMap<String, usize>,
    ) -> Self {
        self.config.unique_count_exact_limits = limits;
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
    /// from the incremental engine, which a CSV source reaches with
    /// `EngineType::Incremental` or, when a sink is set, `EngineType::Auto`.
    /// Other routes (the columnar engine, JSON, Parquet) read without
    /// reporting, so they are bracketed by `Started` and `Finished` alone.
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

    /// Set an async channel for progress events (requires `async-streaming` feature).
    ///
    /// Intermediate events (such as [`ProgressEvent::ChunkProcessed`]) are best-effort
    /// and dropped if the channel is full rather than blocking profiling.
    /// The terminal [`ProgressEvent::Finished`] event uses a slot reserved up front via
    /// `try_reserve_owned()`, guaranteeing delivery without blocking even when the consumer
    /// drains the channel only after profiling completes.
    #[cfg(feature = "async-streaming")]
    pub fn progress_channel(mut self, tx: tokio::sync::mpsc::Sender<ProgressEvent>) -> Self {
        self.progress_sink = ProgressSink::Channel(tx);
        self
    }

    /// Set a source-wide or per-column null vocabulary.
    pub fn null_values(mut self, values: dataprof_core::NullValues) -> Self {
        self.config.null_values = values;
        self
    }

    fn validate_partial(&self) -> Result<(), DataProfilerError> {
        if self.config.null_values != Default::default() {
            return Err(DataProfilerError::invalid_config(
                "null_values requires a full profile",
                "Use analyze_file or profile_stream.",
            ));
        }
        Ok(())
    }

    /// Analyze a file and return a quality report
    pub fn analyze_file<P: AsRef<Path>>(
        &self,
        file_path: P,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        let path = file_path.as_ref();

        let metadata = std::fs::metadata(path);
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
            dataprof_core::binary_input::reject_binary_input_with_format(
                path,
                self.config.format_override.as_ref(),
            )?;
        }
        let is_csv = matches!(format, FileFormat::Csv);

        // Only the incremental CSV engine reports progress as it reads; every
        // other route is bracketed here, so a sink always sees a run start and
        // finish. A sink on `Auto` routes CSV to the incremental engine.
        let bracket = self.progress_sink.is_active()
            && !(is_csv && !matches!(self.config.engine, EngineType::Columnar));
        #[cfg(feature = "async-streaming")]
        let terminal_permit = if bracket {
            self.progress_sink.reserve_terminal()
        } else {
            None
        };
        let source_bytes = metadata.ok().map(|meta| meta.len());
        let started = std::time::Instant::now();
        if bracket {
            self.progress_sink.emit(ProgressEvent::Started {
                estimated_total_rows: None,
                estimated_total_bytes: source_bytes,
            });
        }

        let options = self.analysis_options();
        let result = self.run_file(path, format, &options);
        // Every CSV engine ultimately requires UTF-8, but their raw errors use
        // different variants and wording. Normalize at the shared file boundary
        // so an explicit engine choice cannot regress the product error contract.
        let report = if is_csv {
            result.map_err(|err| map_csv_encoding_error(path, err))?
        } else {
            result?
        };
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
            #[cfg(feature = "async-streaming")]
            if let Some(permit) = terminal_permit {
                permit.send(event);
            } else {
                self.progress_sink.emit(event);
            }
            #[cfg(not(feature = "async-streaming"))]
            self.progress_sink.emit(event);
        }
        Ok(report)
    }

    /// Analyze a DataSource and return a quality report.
    ///
    /// Supports `DataSource::File` synchronously. For `DataSource::Query`, use
    /// `analyze_source_async()` or `analyze_query()` (requires `database` feature).
    pub fn analyze_source(&self, source: &DataSource) -> Result<ProfileReport, DataProfilerError> {
        match source {
            DataSource::File { path, .. } => self.analyze_file(Path::new(path)),
            _ => Err(DataProfilerError::UnsupportedDataSource {
                message: "Only File DataSource is supported in synchronous API. \
                          Use analyze_source_async() for Query/Stream sources."
                    .to_string(),
            }),
        }
    }

    /// Analyze a DataSource asynchronously.
    ///
    /// Supports `DataSource::File` and `DataSource::Query`. For queries, a database
    /// connection must be configured via `.database()` or `.connection_string()`
    /// (requires `database` feature).
    pub async fn analyze_source_async(
        &self,
        source: &DataSource,
    ) -> Result<ProfileReport, DataProfilerError> {
        match source {
            DataSource::File { path, .. } => self.analyze_file(Path::new(path)),
            #[cfg(feature = "database")]
            DataSource::Query { statement, .. } => self.analyze_query(statement).await,
            _ => Err(DataProfilerError::UnsupportedDataSource {
                message: "Unsupported DataSource variant for this configuration.".to_string(),
            }),
        }
    }

    /// Infer the schema (column names + data types) of a file.
    ///
    /// Respects the builder's format override. This is much faster than a full
    /// `analyze_file` — it reads only a small sample of rows. A Parquet file is
    /// answered from its metadata except for text columns, whose type only
    /// their values decide (#693).
    pub fn infer_schema<P: AsRef<Path>>(&self, path: P) -> Result<SchemaResult, DataProfilerError> {
        self.validate_partial()?;
        let path = path.as_ref();
        // `.format()` is a selection even when it repeats the extension.
        // `infer_schema_with_format` for an inferred read would name that
        // format (#1356).
        match self.config.format_override.clone() {
            Some(format) => partial::infer_schema_with_format(path, format),
            None => partial::infer_schema(path),
        }
    }

    /// Quick row count (exact or estimated) for a file.
    ///
    /// Respects the builder's format override. Returns an exact count for small
    /// files and Parquet; an estimate for large CSV/JSON files.
    pub fn quick_row_count<P: AsRef<Path>>(
        &self,
        path: P,
    ) -> Result<RowCountEstimate, DataProfilerError> {
        let path = path.as_ref();
        // `.format()` is a selection even when it repeats the extension.
        // `quick_row_count_with_format` for an inferred read would name that
        // format (#1356).
        match self.config.format_override.clone() {
            Some(format) => partial::quick_row_count_with_format(path, format),
            None => partial::quick_row_count(path),
        }
    }

    /// Analyze file structure with a bounded, lightweight pass.
    ///
    /// Respects the builder's format override. This returns schema, row count,
    /// and sampled per-column counters without running full profiling, quality
    /// metrics, pattern detection, or recommendations.
    pub fn analyze_structure<P: AsRef<Path>>(
        &self,
        path: P,
        max_rows: Option<usize>,
    ) -> Result<StructureReport, DataProfilerError> {
        self.validate_partial()?;
        let path = path.as_ref();
        // `.format()` is a selection even when it repeats the extension.
        // `analyze_structure_with_format` for an inferred read would name that
        // format (#1356).
        match self.config.format_override.clone() {
            Some(format) => partial::analyze_structure_with_format(path, format, max_rows),
            None => partial::analyze_structure(path, max_rows),
        }
    }

    /// Detect file format from extension
    pub fn detect_format(file_path: &Path) -> FileFormat {
        partial::detect_format(file_path)
    }

    /// The format a path is read as: the `.format()` override, else what its
    /// extension says.
    ///
    /// Path-taking entry points ask here, except [`Self::infer_schema`],
    /// [`Self::quick_row_count`], and [`Self::analyze_structure`]. Those three
    /// branch on `format_override` themselves, so a `.format()` that repeats
    /// the extension stays a selection (#1356).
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
        csv_config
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
        validate_csv_syntax(
            self.config.csv_encoding,
            self.config.csv_delimiter.unwrap_or(b','),
            b'"',
        )
    }

    fn validate_source_version(&self) -> Result<(), DataProfilerError> {
        self.config.null_values.validate()?;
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
    /// locale — which is exactly how JSON, Parquet, and the async pipeline came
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
            .with_unique_count_exact_limits(self.config.unique_count_exact_limits.clone())
            .with_unique_keys(self.config.unique_keys.clone())
            .with_unique_keys_exact_limit(self.config.unique_keys_exact_limit)
            .with_semantic_hints(hints)
    }

    /// The metric packs to compute, with an empty quality-dimension selection
    /// folded in.
    ///
    /// Resolved on read rather than in the setters so the outcome does not
    /// depend on whether `quality_dimensions` or `metric_packs` was called
    /// first.
    #[cfg(feature = "database")]
    fn effective_metric_packs(&self) -> Option<Vec<MetricPack>> {
        self.analysis_options().effective_metric_packs()
    }

    /// Reject a stop condition richer than a plain row limit.
    ///
    /// Row-oriented parsers (JSON, Parquet, the Arrow CSV reader) can enforce a
    /// row cap but cannot evaluate byte caps, schema stability, or confidence
    /// thresholds. Silently ignoring those would leave the report claiming
    /// `source_exhausted` with no truncation reason — indistinguishable from a
    /// complete profile, which is exactly the wrong answer for a caller that
    /// asked to stop early.
    fn ensure_row_limit_only(&self, what: &str) -> Result<(), DataProfilerError> {
        if self.config.stop_condition.is_row_limit_only() {
            return Ok(());
        }
        Err(DataProfilerError::invalid_config(
            &format!(
                "{what} supports only row-limit stop conditions (max_rows), not the one supplied"
            ),
            "Use StopCondition::MaxRows, profile a CSV source with the auto or incremental \
             engine, or remove the stop condition.",
        ))
    }

    /// Whether a sampling strategy was configured.
    fn has_sampling(&self) -> bool {
        !matches!(self.config.sampling, SamplingStrategy::None)
    }

    /// Reject sampling on a path that cannot apply it per row.
    ///
    /// The columnar and JSON/Parquet readers materialise batches rather than
    /// deciding row by row. Ignoring the option would produce a full profile
    /// labelled as a sample of everything — the caller's memory and time
    /// assumptions silently discarded.
    fn ensure_no_sampling(&self, what: &str) -> Result<(), DataProfilerError> {
        if !self.has_sampling() {
            return Ok(());
        }
        Err(DataProfilerError::invalid_config(
            &format!("{what} cannot apply a sampling strategy"),
            "Profile a CSV source with the auto or incremental engine, which sample \
             row by row, or remove the sampling strategy.",
        ))
    }

    /// Reject the stop conditions and sampling a reader that materialises
    /// batches cannot apply: the JSON and Parquet parsers, and the columnar
    /// engine on every format.
    fn ensure_batch_reader(&self, what: &str) -> Result<(), DataProfilerError> {
        self.ensure_row_limit_only(what)?;
        self.ensure_no_sampling(what)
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

    /// Build a `CsvParserConfig` for a CSV file, auto-detecting the delimiter
    /// when none was explicitly configured.
    ///
    /// Detection depends on the delimiter alone: setting `csv_flexible` either
    /// way used to skip it, and the reader then split on commas (#1091).
    ///
    /// A file that cannot be opened keeps the config as it is: the engine that
    /// opens it reports why. A header too long to detect is an error here, as
    /// on every other CSV route (#1098).
    ///
    /// Also returns the CSV source metadata the report records: the delimiter
    /// and, when it was detected, what detection saw (#1100). `None` only for
    /// a file that cannot be opened, which never yields a report.
    fn csv_config_for_file(
        &self,
        file_path: &Path,
    ) -> Result<(dataprof_csv::CsvParserConfig, Option<CsvSourceMetadata>), DataProfilerError> {
        let config = self.csv_parser_config();
        if let Some(delimiter) = self.config.csv_delimiter {
            return Ok((config, Some(CsvSourceMetadata::configured(delimiter))));
        }
        let Ok(file) = std::fs::File::open(file_path) else {
            return Ok((config, None));
        };
        let mut reader =
            CsvTextReader::new(std::io::BufReader::new(file), self.config.csv_encoding);
        let (detection, _) = dataprof_csv::detect_delimiter_detailed_with_head(&mut reader)?;
        let delimiter = dataprof_csv::detection_byte(&detection);
        Ok((
            config.with_delimiter(delimiter),
            Some(CsvSourceMetadata::detected(detection)),
        ))
    }

    /// Read a file with the reader its format needs, on the configured engine.
    ///
    /// The one place a synchronous file request is dispatched (#717). Format
    /// dispatch happens here, not inside an engine, so an explicit `.format()`
    /// override is respected even when the extension would pick another
    /// parser; JSON and Parquet reach the same parser whichever engine was
    /// chosen, and only CSV reaches an engine.
    fn run_file(
        &self,
        file_path: &Path,
        format: FileFormat,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        // Every columnar path enforces a row cap, but none can evaluate a
        // richer stop condition per chunk, and none samples row by row.
        if self.config.engine == EngineType::Columnar {
            self.ensure_batch_reader("the columnar engine")?;
        }
        match format {
            FileFormat::Json | FileFormat::Jsonl => {
                self.ensure_batch_reader("the JSON parser")?;
                dataprof_json::analyze_json_file_with_options(
                    file_path,
                    &self.json_config_for(format),
                    options,
                )
            }
            FileFormat::Parquet => {
                #[cfg(feature = "parquet")]
                {
                    self.ensure_batch_reader("the Parquet parser")?;
                    dataprof_parquet::analyze_parquet_with_options(
                        file_path,
                        &self.parquet_config_for_stop(),
                        options,
                    )
                }
                #[cfg(not(feature = "parquet"))]
                {
                    Err(DataProfilerError::UnsupportedFormat {
                        format: "parquet (enable the `parquet` feature)".to_string(),
                    })
                }
            }
            _ => self.run_csv(file_path, options),
        }
    }

    /// Which CSV engine runs this request.
    ///
    /// `Auto` selects between the engines by file shape, except that only the
    /// incremental engine evaluates early-stop conditions, applies a sampling
    /// strategy row by row and reports progress while it reads: a request that
    /// asks for any of them goes there rather than silently scanning the whole
    /// source, returning a full profile, or going quiet.
    fn csv_route(&self) -> Result<CsvRoute, DataProfilerError> {
        match self.config.engine {
            EngineType::Columnar => {
                #[cfg(feature = "arrow")]
                {
                    Ok(CsvRoute::Columnar)
                }
                #[cfg(not(feature = "arrow"))]
                {
                    Err(DataProfilerError::UnsupportedFormat {
                        format: "columnar engine (enable the `arrow` or `parquet` feature)"
                            .to_string(),
                    })
                }
            }
            EngineType::Incremental => Ok(CsvRoute::Incremental),
            EngineType::Auto
                if !matches!(self.config.stop_condition, StopCondition::Never)
                    || self.has_sampling()
                    || self.progress_sink.is_active() =>
            {
                Ok(CsvRoute::Incremental)
            }
            EngineType::Auto => Ok(CsvRoute::Adaptive),
        }
    }

    /// Profile a CSV file on the engine [`csv_route`](Self::csv_route) picks,
    /// each engine built by its one builder below.
    fn run_csv(
        &self,
        file_path: &Path,
        options: &AnalysisOptions,
    ) -> Result<ProfileReport, DataProfilerError> {
        match self.csv_route()? {
            #[cfg(feature = "arrow")]
            CsvRoute::Columnar => {
                // Open the path once and reuse that handle for delimiter
                // detection and every columnar pass (#1465).
                let file = std::fs::File::open(file_path)?;
                self.run_columnar_csv_opened_file(file, file_path, options)
            }
            CsvRoute::Incremental => {
                let (csv_config, csv_metadata) = self.csv_config_for_file(file_path)?;
                self.incremental_engine(options, csv_config)
                    .analyze_file(file_path)
                    .map(|report| with_csv_metadata(report, csv_metadata))
            }
            CsvRoute::Adaptive => {
                let (csv_config, csv_metadata) = self.csv_config_for_file(file_path)?;
                let adaptive = AdaptiveProfiler::from_engines(
                    self.incremental_engine(options, csv_config.clone()),
                );
                #[cfg(feature = "arrow")]
                let adaptive = adaptive.with_arrow_engine(self.arrow_engine(options, csv_config));
                // Format already resolved here; skip the engine's
                // extension-based Parquet redetection so explicit `.format()`
                // overrides win.
                adaptive
                    .analyze_csv_file(file_path)
                    .map(|report| with_csv_metadata(report, csv_metadata))
            }
        }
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

        let (csv_config, csv_metadata) = match self.config.csv_delimiter {
            Some(delimiter) => (
                self.csv_parser_config(),
                CsvSourceMetadata::configured(delimiter),
            ),
            None => {
                (&file).rewind()?;
                let mut reader =
                    CsvTextReader::new(std::io::BufReader::new(&file), self.config.csv_encoding);
                let (detection, _) =
                    dataprof_csv::detect_delimiter_detailed_with_head(&mut reader)?;
                let delimiter = dataprof_csv::detection_byte(&detection);
                (
                    self.csv_parser_config().with_delimiter(delimiter),
                    CsvSourceMetadata::detected(detection),
                )
            }
        };
        let report = self
            .arrow_engine(options, csv_config)
            .analyze_csv_opened_file(file, file_path)?;
        Ok(with_csv_metadata(report, Some(csv_metadata)))
    }

    /// The incremental CSV engine, configured for this request.
    fn incremental_engine(
        &self,
        options: &AnalysisOptions,
        csv_config: dataprof_csv::CsvParserConfig,
    ) -> dataprof_engines::streaming::IncrementalProfiler {
        let profiler = dataprof_engines::streaming::IncrementalProfiler::new()
            .chunk_size(self.config.chunk_size.clone())
            .sampling(self.config.sampling.clone())
            .stop_condition(self.config.stop_condition.clone())
            .progress(self.progress_sink.clone(), self.config.progress_interval)
            .analysis_options(options.clone())
            .csv_config(csv_config)
            .csv_encoding(self.config.csv_encoding)
            .content_digest(self.text_content_digest());
        match self.config.memory_limit_mb {
            Some(mb) => profiler.memory_limit_mb(mb),
            None => profiler,
        }
    }

    /// The Arrow CSV engine, configured for this request.
    #[cfg(feature = "arrow")]
    fn arrow_engine(
        &self,
        options: &AnalysisOptions,
        csv_config: dataprof_csv::CsvParserConfig,
    ) -> dataprof_engines::columnar::ArrowProfiler {
        // ArrowProfiler reads the row cap off the CSV config; the incremental
        // engine evaluates the stop condition itself, so only set it here.
        let profiler = dataprof_engines::columnar::ArrowProfiler::new()
            .analysis_options(options.clone())
            .csv_config(csv_config.max_rows(self.stop_max_rows()))
            .csv_encoding(self.config.csv_encoding)
            .content_digest(self.text_content_digest());
        match self.config.memory_limit_mb {
            Some(mb) => profiler.memory_limit_mb(mb),
            None => profiler,
        }
    }
}

/// The CSV engine a request runs on, decided by [`Profiler::csv_route`].
enum CsvRoute {
    Incremental,
    #[cfg(feature = "arrow")]
    Columnar,
    /// The adaptive selector, over the incremental engine and (with the
    /// `arrow` feature) the Arrow one.
    Adaptive,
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

// ---------------------------------------------------------------------------
// Database API (feature-gated)
// ---------------------------------------------------------------------------

#[cfg(feature = "database")]
impl Profiler {
    /// Profile a database query or table asynchronously.
    ///
    /// Requires a database backend feature (`postgres`, `mysql`, or `sqlite`)
    /// and a connection configured via [`Self::database`] or
    /// [`Self::connection_string`].
    ///
    /// Quality metrics are computed by default. Use [`.quality_dimensions()`](Self::quality_dimensions)
    /// to select a subset.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use dataprof::Profiler;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let report = Profiler::new()
    ///     .connection_string("sqlite:///tmp/test.db")
    ///     .analyze_query("SELECT * FROM users")
    ///     .await?;
    /// println!("Rows: {}", report.execution.rows_processed);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn analyze_query(&self, query: &str) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        // Semantic hints are applied and validated inside
        // `analyze_database_with_options`, matching the file routes.
        let report = dataprof_db::analyze_database_with_options(
            self.database_config()?,
            query,
            &self.analysis_options(),
        )
        .await?;
        Ok(self.apply_source_version(report))
    }

    /// Profile a database query without computing quality metrics.
    ///
    /// Faster than `analyze_query()` since it skips
    /// ISO 25012 quality metric computation.
    pub async fn analyze_query_no_quality(
        &self,
        query: &str,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.validate_source_version()?;
        // The configured selection minus the quality pack, rather than a
        // separate code path: statistics, patterns, and the locale still apply.
        let packs = self
            .effective_metric_packs()
            .unwrap_or_else(MetricPack::all)
            .into_iter()
            .filter(|pack| *pack != MetricPack::Quality)
            .collect();
        let options = self.analysis_options().with_metric_packs(Some(packs));

        let report =
            dataprof_db::analyze_database_with_options(self.database_config()?, query, &options)
                .await?;
        Ok(self.apply_source_version(report))
    }

    /// The configured database connection, or the error that says none was set.
    fn database_config(&self) -> Result<DatabaseConfig, DataProfilerError> {
        self.config
            .database_config
            .clone()
            .ok_or(DataProfilerError::DatabaseConfigError {
            message:
                "No database connection configured. Use .database() or .connection_string() first."
                    .to_string(),
        })
    }
}

// ---------------------------------------------------------------------------
// Async streaming API (feature-gated)
// ---------------------------------------------------------------------------

#[cfg(feature = "async-streaming")]
impl Profiler {
    /// Profile data from any async byte stream.
    ///
    /// With `async-streaming`, this method consumes CSV, JSON, or JSONL
    /// incrementally and returns a [`ProfileReport`]. The streaming path
    /// ignores [`EngineType`].
    ///
    /// With `parquet` also enabled, a fully materialized [`crate::BytesSource`]
    /// can provide the random access Parquet needs. For paths use
    /// [`Self::profile_file`]. HTTP Parquet uses [`Self::profile_url`] with
    /// `parquet-async`.
    ///
    /// See the [byte-buffer example](crate#profile-bytes) for the direct
    /// `bytes` and `tokio` dependencies.
    pub async fn profile_stream(
        &self,
        source: impl dataprof_engines::streaming::AsyncDataSource,
    ) -> Result<ProfileReport, DataProfilerError> {
        self.profile_stream_with_digest(source, false).await
    }

    async fn profile_stream_with_digest(
        &self,
        source: impl dataprof_engines::streaming::AsyncDataSource,
        content_digest: bool,
    ) -> Result<ProfileReport, DataProfilerError> {
        use dataprof_engines::streaming::AsyncStreamingProfiler;

        self.validate_source_version()?;
        let source_info = source.source_info();
        // A fully materialized byte buffer supports random access: route it to
        // the same blocking Parquet reader the sync path uses, so
        // `profile_bytes(..., format="parquet")` stops being refused (gh #551).
        // A Parquet source that is a true stream is handed back unconsumed and
        // reaches the streaming profiler below, which refuses it by name.
        let source = if source_info.format == FileFormat::Parquet {
            match source.take_bytes() {
                Ok(data) => {
                    return self.profile_parquet_buffer(data, &source_info.label).await;
                }
                Err(unconsumed) => unconsumed,
            }
        } else {
            source
        };

        let mut profiler = AsyncStreamingProfiler::new()
            .chunk_size(self.config.chunk_size.clone())
            .sampling(self.config.sampling.clone())
            .stop_condition(self.config.stop_condition.clone())
            .json_error_policy(self.config.json_error_policy)
            .progress(self.progress_sink.clone(), self.config.progress_interval)
            .content_digest(content_digest);

        if let Some(mb) = self.config.memory_limit_mb {
            profiler = profiler.memory_limit_mb(mb);
        }
        if let Some(flexible) = self.config.csv_flexible {
            profiler = profiler.csv_flexible(flexible);
        }
        if let Some(delimiter) = self.config.csv_delimiter {
            profiler = profiler.csv_delimiter(delimiter);
        }
        let options = self.analysis_options();
        profiler = profiler.analysis_options(options.clone());

        let report = self.apply_source_version(profiler.analyze_stream(source).await?);
        self.validate_semantic_hints(&options, &report)?;
        Ok(report)
    }

    /// Profile a materialized Parquet buffer on the blocking reader.
    ///
    /// Split out of [`profile_stream`](Self::profile_stream) so the feature gate
    /// lives in one place instead of inside a match arm that must still yield a
    /// source on the other branch.
    async fn profile_parquet_buffer(
        &self,
        data: bytes::Bytes,
        label: &str,
    ) -> Result<ProfileReport, DataProfilerError> {
        #[cfg(feature = "parquet")]
        {
            self.ensure_batch_reader("the async Parquet reader")?;
            let name = label.to_string();
            let options = self.analysis_options();
            let task_options = options.clone();
            let parquet_config = self.parquet_config_for_stop();
            let report = tokio::task::spawn_blocking(move || {
                dataprof_parquet::analyze_parquet_bytes_with_options(
                    data,
                    &name,
                    &parquet_config,
                    &task_options,
                )
            })
            .await
            // A JoinError means the blocking task panicked or was cancelled;
            // nothing the caller can change about the call avoids it.
            .map_err(|e| {
                DataProfilerError::streaming_error(&format!("Blocking task failed: {e}"))
            })??;
            let report = self.apply_source_version(report);
            self.validate_semantic_hints(&options, &report)?;
            Ok(report)
        }
        #[cfg(not(feature = "parquet"))]
        {
            let _ = (data, label);
            Err(DataProfilerError::UnsupportedFormat {
                format: "parquet (enable the `parquet` feature)".to_string(),
            })
        }
    }

    /// Profile a local file asynchronously.
    ///
    /// Detects the format from the file extension (override with [`.format()`](Self::format)).
    /// All formats are supported, including Parquet (handled via `spawn_blocking`).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use dataprof::Profiler;
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let report = Profiler::new().profile_file("data.csv").await?;
    /// println!("Rows: {}", report.execution.rows_processed);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn profile_file<P: AsRef<Path>>(
        &self,
        file_path: P,
    ) -> Result<ProfileReport, DataProfilerError> {
        use dataprof_engines::streaming::async_source::AsyncSourceInfo;

        self.validate_source_version()?;
        let path = file_path.as_ref();
        let metadata = tokio::fs::metadata(path).await;
        DataProfilerError::reject_directory(path, metadata.as_ref().ok())?;
        let format = self.resolve_format(path);
        if !matches!(format, FileFormat::Parquet) {
            dataprof_core::binary_input::reject_binary_input_with_format(
                path,
                self.config.format_override.as_ref(),
            )?;
        }

        match format {
            FileFormat::Parquet => {
                #[cfg(feature = "parquet")]
                {
                    self.ensure_batch_reader("the async Parquet parser")?;
                    // Parquet requires seeking — delegate to sync parser on a blocking thread.
                    let path = path.to_path_buf();
                    let options = self.analysis_options();
                    let task_options = options.clone();
                    let parquet_config = self.parquet_config_for_stop();
                    let report = tokio::task::spawn_blocking(move || {
                        dataprof_parquet::analyze_parquet_with_options(
                            &path,
                            &parquet_config,
                            &task_options,
                        )
                    })
                    .await
                    .map_err(|e| {
                        // A JoinError means the blocking task panicked or was
                        // cancelled; there is nothing the caller can change
                        // about the call to avoid it, so offer no remedy —
                        // the same answer the other JoinError sites give.
                        DataProfilerError::streaming_error(&format!("Blocking task failed: {e}"))
                    })??;
                    let report = self.apply_source_version(report);
                    self.validate_semantic_hints(&options, &report)?;
                    Ok(report)
                }
                #[cfg(not(feature = "parquet"))]
                {
                    Err(DataProfilerError::UnsupportedFormat {
                        format: "parquet (enable the `parquet` feature)".to_string(),
                    })
                }
            }
            FileFormat::Csv | FileFormat::Json | FileFormat::Jsonl => {
                let file = tokio::fs::File::open(path).await.map_err(|e| {
                    DataProfilerError::io_with_source(format!("{}: {e}", path.display()), e)
                })?;
                // From the handle that is read and hashed, so size and mtime
                // describe the same file even if the path is replaced meanwhile.
                let metadata = file.metadata().await.map_err(|e| {
                    DataProfilerError::io_with_source(format!("{}: {e}", path.display()), e)
                })?;
                let path_str = path.display().to_string();
                let size_bytes = metadata.len();
                let modified_at = dataprof_core::source::file_modified_at(&metadata);
                let info = AsyncSourceInfo::new(path_str.clone(), format.clone())
                    .size_hint(Some(size_bytes));
                let mut report = self
                    .profile_stream_with_digest((file, info), self.text_content_digest())
                    .await?;
                report.data_source = DataSource::File {
                    path: path_str,
                    format,
                    size_bytes,
                    modified_at,
                    parquet_metadata: None,
                    csv_metadata: report.data_source.csv_metadata().cloned(),
                };
                Ok(report)
            }
            FileFormat::Unknown(ref ext) => Err(DataProfilerError::UnsupportedDataSource {
                message: format!(
                    "Unknown file format '.{ext}'. Use .format() to override detection."
                ),
            }),
            // `Arrow` names an Arrow C stream, which a file path never is.
            other => Err(DataProfilerError::UnsupportedDataSource {
                message: format!(
                    "The {other} format has no file reader. \
                     Use .format() with csv, json, jsonl or parquet."
                ),
            }),
        }
    }

    /// Infer schema from any async byte stream.
    ///
    /// True async — no file path needed. Reads up to 1000 rows for
    /// CSV/JSON/JSONL. Parquet is not supported (requires seeking).
    pub async fn infer_schema_stream(
        &self,
        source: impl dataprof_engines::streaming::AsyncDataSource,
    ) -> Result<SchemaResult, DataProfilerError> {
        self.validate_partial()?;
        partial::infer_schema_stream(source).await
    }

    /// Quick row count from any async byte stream.
    ///
    /// True async — always a full scan (no sampling, since stream size is
    /// unknown). Parquet is not supported (requires seeking).
    pub async fn quick_row_count_stream(
        &self,
        source: impl dataprof_engines::streaming::AsyncDataSource,
    ) -> Result<RowCountEstimate, DataProfilerError> {
        partial::quick_row_count_stream(source).await
    }
}

#[cfg(feature = "async-streaming")]
impl Profiler {
    /// Profile data from a remote URL.
    ///
    /// Supports CSV, JSON, and JSONL when `async-streaming` is enabled. Remote
    /// Parquet additionally requires the `parquet-async` feature so the footer
    /// can be fetched via HTTP Range requests without downloading the entire
    /// file.
    ///
    /// Format is detected from the URL path extension. Use [`.format()`](Self::format)
    /// to override when the URL has no extension (e.g., API endpoints).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use dataprof::{Profiler, FileFormat};
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let report = Profiler::new()
    ///     .format(FileFormat::Csv)
    ///     .profile_url("https://example.com/api/data")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn profile_url(&self, url: &str) -> Result<ProfileReport, DataProfilerError> {
        use dataprof_engines::streaming::async_source::{AsyncSourceInfo, ReqwestSource};

        self.validate_source_version()?;
        // Validate URL shape up-front so callers get a clear error instead of
        // reqwest's opaque "builder error" when the scheme is missing or wrong.
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(DataProfilerError::UnsupportedDataSource {
                message: format!(
                    "Invalid URL '{}': expected an http:// or https:// scheme. \
                     For local files use `analyze_file()` instead.",
                    dataprof_core::redact_url(url)
                ),
            });
        }

        // Detect format from URL path, respecting format_override.
        // Extract the last path segment to avoid OS-specific Path parsing issues
        // (e.g., Windows treating "https:" as a drive prefix).
        let format = self.resolve_format(Path::new(url_last_path_segment(url)));

        match format {
            FileFormat::Parquet => {
                #[cfg(feature = "parquet-async")]
                {
                    self.ensure_batch_reader("the remote Parquet reader")?;
                    let options = self.analysis_options();
                    let report = dataprof_parquet::analyze_parquet_async_http_with_options(
                        url,
                        &self.parquet_config_for_stop(),
                        &options,
                    )
                    .await?;
                    let report = self.apply_source_version(report);
                    self.validate_semantic_hints(&options, &report)?;
                    Ok(report)
                }

                #[cfg(not(feature = "parquet-async"))]
                {
                    Err(DataProfilerError::UnsupportedDataSource {
                        message: "Remote Parquet profiling requires the 'parquet-async' feature. Rebuild with 'parquet-async' to read Parquet over HTTP.".to_string(),
                    })
                }
            }
            FileFormat::Csv | FileFormat::Json | FileFormat::Jsonl => {
                let response = reqwest::get(url).await.map_err(|e| {
                    // The error prints the requested URL with its query.
                    let e = e.without_url();
                    DataProfilerError::streaming_with_source(
                        format!(
                            "HTTP request failed: {e} for url ({})",
                            dataprof_core::redact_url(url)
                        ),
                        "Check the URL and network connectivity",
                        e,
                    )
                })?;

                let status = response.status();
                if !status.is_success() {
                    return Err(DataProfilerError::streaming_with_suggestion(
                        format!("HTTP {status} for {}", dataprof_core::redact_url(url)),
                        "Check that the URL is public and the server is up",
                    ));
                }

                let size_hint = response.content_length();
                let source = ReqwestSource::new(
                    response,
                    AsyncSourceInfo::new(dataprof_core::redact_url(url), format)
                        .size_hint(size_hint)
                        .source_system(dataprof_core::StreamSourceSystem::Http),
                );
                self.profile_stream(source).await
            }
            // The URL, not the extension, names what failed: an extension read
            // from a malformed URL can hold part of a password.
            FileFormat::Unknown(_) => Err(DataProfilerError::UnsupportedDataSource {
                message: format!(
                    "Cannot tell the data format of {} from its path. \
                     Use .format() to specify the data format.",
                    dataprof_core::redact_url(url)
                ),
            }),
            // `Arrow` names an Arrow C stream, which a URL body never is.
            other => Err(DataProfilerError::UnsupportedDataSource {
                message: format!(
                    "The {other} format has no URL reader. \
                     Use .format() with csv, json, jsonl or parquet."
                ),
            }),
        }
    }
}

/// The last segment of a URL's path: never the user name, password, host,
/// query or fragment. A URL without a path gives the empty string.
#[cfg(feature = "async-streaming")]
fn url_last_path_segment(url: &str) -> &str {
    let location = &url[..url.find(['?', '#']).unwrap_or(url.len())];
    let after_scheme = location
        .find("://")
        .map_or(location, |index| &location[index + 3..]);
    // URL parsers skip extra slashes before the authority and read a backslash
    // as a slash, as `redact_url` does.
    let after_scheme = after_scheme.trim_start_matches(['/', '\\']);
    match after_scheme.find(['/', '\\']) {
        Some(path_start) => after_scheme[path_start..]
            .rsplit(['/', '\\'])
            .next()
            .unwrap_or(""),
        None => "",
    }
}

/// True when the error stems from the input not being valid UTF-8.
///
/// Both the incremental (`IoError: ... valid UTF-8`) and Arrow
/// (`... invalid UTF-8 data`) engines report this differently, so match the
/// substring their messages share.
fn is_utf8_error(err: &DataProfilerError) -> bool {
    err.to_string().to_ascii_lowercase().contains("utf-8")
}

/// Turn a raw engine failure on non-UTF-8 input into one clear encoding
/// diagnostic. Non-encoding errors pass through untouched.
fn map_csv_encoding_error(file_path: &Path, err: DataProfilerError) -> DataProfilerError {
    if !is_utf8_error(&err) {
        return err;
    }
    match dataprof_csv::diagnose_non_utf8(file_path) {
        Some(diagnostic) => DataProfilerError::EncodingError {
            path: file_path.display().to_string(),
            detail: diagnostic.detail(),
            guess: diagnostic.guess.to_string(),
        },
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
            let mut profiler = Profiler::new().engine(EngineType::Columnar);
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
