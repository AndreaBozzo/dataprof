use std::path::Path;

fn can_retry_with_another_parser(error: &DataProfilerError) -> bool {
    use std::error::Error;

    if !matches!(
        error,
        DataProfilerError::CsvParsingError { .. } | DataProfilerError::ArrowError { .. }
    ) {
        return false;
    }
    // Both CSV parsers expose UTF-8 failures in their diagnostic text.
    if error.to_string().to_ascii_lowercase().contains("utf-8") {
        return false;
    }
    let mut cause = error.source();
    while let Some(current) = cause {
        if current.downcast_ref::<std::io::Error>().is_some() {
            return false;
        }
        if let Some(csv_error) = current.downcast_ref::<csv::Error>()
            && matches!(
                csv_error.kind(),
                csv::ErrorKind::Io(_) | csv::ErrorKind::Utf8 { .. }
            )
        {
            return false;
        }
        cause = current.source();
    }
    true
}

use dataprof_core::execution::{RecoveryEvent, RecoveryKind};
use dataprof_core::{
    AnalysisOptions, ChunkSize, DataProfilerError, Locale, MetricPack, QualityDimension,
    SemanticHints,
};
use dataprof_csv::CsvParserConfig;
#[cfg(feature = "arrow")]
use dataprof_parquet::ArrowProfiler;
use dataprof_runtime::ProfileReport;

use crate::streaming::IncrementalProfiler;

/// Internal engine type for adaptive selection.
///
/// Not part of the public API — users interact via `EngineType` in `api/mod.rs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InternalEngineType {
    #[cfg(feature = "arrow")]
    Arrow,
    Incremental,
}

impl InternalEngineType {
    fn name(&self) -> &'static str {
        match self {
            #[cfg(feature = "arrow")]
            Self::Arrow => "columnar",
            Self::Incremental => "incremental",
        }
    }
}

/// Adaptive profiler that selects the best engine for a given file.
///
/// The columnar (Arrow) engine is the default: it is faster than the
/// incremental one and holds its memory flat, and it reports the same profile.
/// The incremental engine runs when no columnar engine was handed over, when
/// the CSV settings or null vocabulary are ones only it applies (whitespace
/// trimming, blank fields kept as values), and as the fallback when the
/// columnar engine fails on a parser-specific error.
///
/// It holds the engines it chooses between, configured, and no settings of its
/// own: whoever builds the engines decides what they run with, so a setting
/// cannot reach one engine through this selector and miss the other (#717).
pub struct AdaptiveProfiler {
    incremental: IncrementalProfiler,
    /// `None` when the caller handed over only the incremental engine; the
    /// selector then never picks Arrow.
    #[cfg(feature = "arrow")]
    arrow: Option<ArrowProfiler>,
}

impl AdaptiveProfiler {
    pub fn new() -> Self {
        Self {
            incremental: IncrementalProfiler::new(),
            #[cfg(feature = "arrow")]
            arrow: Some(ArrowProfiler::new()),
        }
    }

    /// Select over engines the caller has already configured, starting with
    /// the incremental one. Without [`with_arrow_engine`](Self::with_arrow_engine)
    /// every file goes to it.
    ///
    /// The CSV settings that steer the choice (the delimiter for the width
    /// probe, strict parsing for the fallback) are read from `incremental`, so
    /// an Arrow engine added later should carry the same CSV configuration.
    pub fn from_engines(incremental: IncrementalProfiler) -> Self {
        Self {
            incremental,
            #[cfg(feature = "arrow")]
            arrow: None,
        }
    }

    /// Add the configured Arrow engine the selector may choose for wide,
    /// numeric CSV files.
    #[cfg(feature = "arrow")]
    pub fn with_arrow_engine(mut self, arrow: ArrowProfiler) -> Self {
        self.arrow = Some(arrow);
        self
    }

    /// Set the whole analysis selection on both engines, replacing any
    /// selection the per-option setters made before it.
    pub fn analysis_options(mut self, options: AnalysisOptions) -> Self {
        #[cfg(feature = "arrow")]
        {
            self.arrow = self
                .arrow
                .map(|arrow| arrow.analysis_options(options.clone()));
        }
        self.incremental = self.incremental.analysis_options(options);
        self
    }

    fn update_options(self, update: impl FnOnce(AnalysisOptions) -> AnalysisOptions) -> Self {
        let options = update(self.incremental.options().clone());
        self.analysis_options(options)
    }

    /// Set the memory limit, in MB, on both engines.
    pub fn memory_limit_mb(mut self, limit: usize) -> Self {
        #[cfg(feature = "arrow")]
        {
            self.arrow = self.arrow.map(|arrow| arrow.memory_limit_mb(limit));
        }
        self.incremental = self.incremental.memory_limit_mb(limit);
        self
    }

    /// Set the per-chunk read size, in bytes, for the streaming engine.
    pub fn chunk_size(mut self, chunk_size: ChunkSize) -> Self {
        self.incremental = self.incremental.chunk_size(chunk_size);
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

    /// Set the CSV settings on both engines.
    pub fn csv_config(mut self, config: CsvParserConfig) -> Self {
        #[cfg(feature = "arrow")]
        {
            self.arrow = self.arrow.map(|arrow| arrow.csv_config(config.clone()));
        }
        self.incremental = self.incremental.csv_config(config);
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

    /// Analyze a file, auto-selecting the best engine.
    ///
    /// Parquet files bypass engine selection entirely (native parser).
    pub fn analyze_file(&self, file_path: &Path) -> Result<ProfileReport, DataProfilerError> {
        self.incremental.options().null_values().validate()?;
        // Parquet has its own parser — short-circuit
        #[cfg(feature = "parquet")]
        if is_parquet(file_path) {
            return dataprof_parquet::analyze_parquet_with_options(
                file_path,
                &dataprof_parquet::ParquetConfig::default(),
                self.incremental.options(),
            );
        }

        #[cfg(not(feature = "parquet"))]
        if is_parquet(file_path) {
            return Err(DataProfilerError::UnsupportedFormat {
                format: "parquet (enable the `parquet` feature)".to_string(),
            });
        }

        self.analyze_csv_file(file_path)
    }

    /// CSV-only adaptive analysis: skips Parquet extension detection so callers
    /// that have already resolved the format (e.g. via an explicit override)
    /// are not silently re-routed to the Parquet parser.
    pub fn analyze_csv_file(&self, file_path: &Path) -> Result<ProfileReport, DataProfilerError> {
        self.incremental.options().null_values().validate()?;
        let engine = if self.incremental.options().null_values().keeps_blanks() {
            InternalEngineType::Incremental
        } else {
            self.select_engine()
        };
        log::info!("Engine selected: {:?}", engine);
        self.analyze_csv_with_runner(engine, |engine| self.try_engine(engine, file_path))
    }

    fn analyze_csv_with_runner(
        &self,
        engine: InternalEngineType,
        mut run_engine: impl FnMut(&InternalEngineType) -> Result<ProfileReport, DataProfilerError>,
    ) -> Result<ProfileReport, DataProfilerError> {
        let result = run_engine(&engine);

        // On failure, try the other engine as fallback
        match result {
            Ok(report) => Ok(report),
            Err(primary_err) => {
                // Only parser-specific failures can benefit from a different
                // engine. Source, configuration and encoding failures keep
                // their original cause and do not read the input twice.
                if !can_retry_with_another_parser(&primary_err) {
                    return Err(primary_err);
                }
                // Likewise when the caller asked for strict CSV parsing: they
                // opted out of recovery, so retrying under a second parser only
                // trades their actionable diagnostic for "all engines failed".
                if self
                    .incremental
                    .csv_parser_config()
                    .is_some_and(|c| !c.flexible)
                    && matches!(primary_err, DataProfilerError::CsvParsingError { .. })
                {
                    return Err(primary_err);
                }
                #[cfg(feature = "arrow")]
                let fallback = match engine {
                    InternalEngineType::Arrow => InternalEngineType::Incremental,
                    InternalEngineType::Incremental if self.arrow.is_some() => {
                        InternalEngineType::Arrow
                    }
                    InternalEngineType::Incremental => InternalEngineType::Incremental,
                };
                #[cfg(not(feature = "arrow"))]
                let fallback = InternalEngineType::Incremental;
                log::warn!("Fallback: {:?} → {:?} — {}", engine, fallback, primary_err);
                run_engine(&fallback)
                    .map(|mut report| {
                        // The failed primary precedes any recovery within the
                        // fallback engine. Preserve that chronological order.
                        report
                            .execution
                            .recovery_events
                            .get_or_insert_with(Vec::new)
                            .insert(
                                0,
                                RecoveryEvent {
                                    kind: RecoveryKind::EngineFallback,
                                    attempted: engine.name().to_string(),
                                    retry: fallback.name().to_string(),
                                    error: primary_err.to_string(),
                                },
                            );
                        report
                    })
                    .map_err(|fallback_err| DataProfilerError::AllEnginesFailed {
                        // The `AllEnginesFailed` variant already prefixes
                        // "All engines failed: "; don't repeat it here.
                        message: format!(
                            "Primary ({:?}): {}. Fallback ({:?}): {}.",
                            engine, primary_err, fallback, fallback_err
                        ),
                    })
            }
        }
    }

    /// The engine a CSV file runs on first: the columnar one, unless the
    /// request carries a setting only the incremental engine applies, or no
    /// columnar engine was handed over.
    ///
    /// Whitespace trimming happens in the incremental reader. The columnar
    /// decode does not trim, so the request stays on the engine that does.
    /// Blank fields kept as values are checked by the caller: see
    /// [`analyze_csv_file`](Self::analyze_csv_file).
    fn select_engine(&self) -> InternalEngineType {
        #[cfg(feature = "arrow")]
        if self.arrow.is_some()
            && !self
                .incremental
                .csv_parser_config()
                .is_some_and(|config| config.trim_whitespace)
        {
            return InternalEngineType::Arrow;
        }
        InternalEngineType::Incremental
    }

    fn try_engine(
        &self,
        engine_type: &InternalEngineType,
        file_path: &Path,
    ) -> Result<ProfileReport, DataProfilerError> {
        match engine_type {
            #[cfg(feature = "arrow")]
            InternalEngineType::Arrow => match &self.arrow {
                Some(arrow) => arrow.analyze_csv_file(file_path),
                // The selector picks Arrow only when it holds one.
                None => Err(DataProfilerError::invalid_config(
                    "the adaptive profiler was given no columnar engine",
                    "Add one with AdaptiveProfiler::with_arrow_engine.",
                )),
            },
            InternalEngineType::Incremental => self.incremental.analyze_file(file_path),
        }
    }
}

impl Default for AdaptiveProfiler {
    fn default() -> Self {
        Self::new()
    }
}

fn is_parquet(file_path: &Path) -> bool {
    let has_parquet_extension = file_path
        .extension()
        .map(|ext| ext.eq_ignore_ascii_case("parquet"))
        .unwrap_or(false);

    #[cfg(feature = "parquet")]
    {
        has_parquet_extension || dataprof_parquet::is_parquet_file(file_path)
    }
    #[cfg(not(feature = "parquet"))]
    {
        has_parquet_extension
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_adaptive_profiler_basic() -> Result<()> {
        let profiler = AdaptiveProfiler::new();

        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,age,salary")?;
        writeln!(temp_file, "Alice,25,50000")?;
        writeln!(temp_file, "Bob,30,60000")?;
        temp_file.flush()?;

        let report = profiler.analyze_file(temp_file.path())?;

        assert_eq!(report.column_profiles.len(), 3);
        assert_eq!(report.execution.rows_processed, 2);
        assert_eq!(report.execution.recovery_events, Some(vec![]));

        Ok(())
    }

    #[test]
    fn test_quoted_csv() -> Result<()> {
        let profiler = AdaptiveProfiler::new();

        let mut temp_file = NamedTempFile::new()?;
        writeln!(temp_file, "name,data")?;
        writeln!(temp_file, "test,\"complex,data\"with\"quotes\"")?;
        temp_file.flush()?;

        let report = profiler.analyze_file(temp_file.path())?;
        assert_eq!(report.column_profiles.len(), 2);

        Ok(())
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn failed_primary_engine_is_recorded_on_successful_fallback() -> Result<()> {
        let mut file = NamedTempFile::new()?;
        writeln!(
            file,
            "{}",
            (0..20)
                .map(|i| format!("c{i}"))
                .collect::<Vec<_>>()
                .join(",")
        )?;
        writeln!(file, "{}", ["1"; 20].join(","))?;
        file.flush()?;

        // Inject a primary failure at the runner boundary, then run the real
        // fallback engine. No dependency on parser quirks or memory pressure.
        let profiler = AdaptiveProfiler::new();
        assert_eq!(profiler.select_engine(), InternalEngineType::Arrow);
        let primary_error = DataProfilerError::arrow_error("forced primary failure");
        let mut attempts = Vec::new();
        let report = profiler.analyze_csv_with_runner(InternalEngineType::Arrow, |engine| {
            attempts.push(engine.clone());
            if *engine == InternalEngineType::Arrow {
                Err(DataProfilerError::arrow_error("forced primary failure"))
            } else {
                profiler.try_engine(engine, file.path())
            }
        })?;
        assert_eq!(
            attempts,
            vec![InternalEngineType::Arrow, InternalEngineType::Incremental]
        );
        assert_eq!(report.execution.engine.as_deref(), Some("incremental"));
        assert_eq!(report.execution.rows_processed, 1);
        assert_eq!(report.execution.ragged_row_count, Some(0));
        assert_eq!(
            report.execution.recovery_events,
            Some(vec![RecoveryEvent {
                kind: RecoveryKind::EngineFallback,
                attempted: "columnar".into(),
                retry: "incremental".into(),
                error: primary_error.to_string(),
            }])
        );

        // Explicit strict parsing must still fail rather than recovering.
        let strict = AdaptiveProfiler::new().csv_config(CsvParserConfig {
            flexible: false,
            ..Default::default()
        });
        writeln!(file, "2")?;
        file.flush()?;
        assert!(matches!(
            strict.analyze_file(file.path()),
            Err(DataProfilerError::CsvParsingError { .. })
        ));
        Ok(())
    }

    #[test]
    fn failed_retries_remain_errors() {
        let profiler = AdaptiveProfiler::new();
        let mut attempts = 0;
        let error = profiler
            .analyze_csv_with_runner(InternalEngineType::Incremental, |_| {
                attempts += 1;
                Err(DataProfilerError::arrow_error(&format!(
                    "failure {attempts}"
                )))
            })
            .unwrap_err();
        assert_eq!(attempts, 2);
        assert!(matches!(&error, DataProfilerError::AllEnginesFailed { .. }));
        assert!(error.to_string().contains("failure 1"));
        assert!(error.to_string().contains("failure 2"));
    }

    #[test]
    fn source_failures_never_retry_another_engine() {
        let factories: [fn() -> DataProfilerError; 7] = [
            || {
                DataProfilerError::io_error(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "denied",
                ))
            },
            || DataProfilerError::FileNotFound {
                path: "missing.csv".into(),
            },
            || DataProfilerError::EncodingError {
                path: "data.csv".into(),
                detail: "invalid UTF-8".into(),
                guess: "latin-1".into(),
            },
            || DataProfilerError::arrow_error("invalid UTF-8 data"),
            || {
                DataProfilerError::arrow_with_source(
                    "source failed",
                    std::io::Error::other("read failed"),
                )
            },
            || DataProfilerError::streaming_error("worker failed"),
            || DataProfilerError::from(csv::Error::from(std::io::Error::other("read failed"))),
        ];
        let mut wrong = Vec::new();
        for make_error in factories {
            let expected = make_error().to_string();
            let mut attempts = 0;
            let returned = AdaptiveProfiler::new()
                .analyze_csv_with_runner(InternalEngineType::Incremental, |_| {
                    attempts += 1;
                    Err(make_error())
                })
                .unwrap_err();
            if attempts != 1 || returned.to_string() != expected {
                wrong.push(format!(
                    "{expected}: {attempts} attempts, returned {returned}"
                ));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn actual_arrow_csv_read_failure_preserves_io_cause_without_retry() {
        use arrow::csv::ReaderBuilder;
        use arrow::datatypes::{DataType, Field, Schema};
        use std::error::Error;
        use std::sync::Arc;

        struct FailedRead;
        impl std::io::Read for FailedRead {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "denied",
                ))
            }
        }

        // The profiler uses ReaderBuilder with an explicit schema, not
        // Format::infer_schema's string-only map_csv_error path in Arrow 60.
        let make_error = || {
            let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, true)]));
            let error = ReaderBuilder::new(schema)
                .with_header(true)
                .build(FailedRead)
                .unwrap()
                .next()
                .unwrap()
                .unwrap_err();
            assert!(matches!(error, arrow::error::ArrowError::IoError(..)));
            DataProfilerError::arrow_with_source(error.to_string(), error)
        };
        let expected = make_error().to_string();
        let mut attempts = 0;
        let returned = AdaptiveProfiler::new()
            .analyze_csv_with_runner(InternalEngineType::Arrow, |_| {
                attempts += 1;
                Err(make_error())
            })
            .unwrap_err();
        assert_eq!(attempts, 1);
        assert_eq!(returned.to_string(), expected);
        assert_eq!(
            returned
                .source()
                .unwrap()
                .source()
                .unwrap()
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .kind(),
            std::io::ErrorKind::PermissionDenied,
        );
    }

    /// The columnar engine is the default whatever the file looks like: narrow,
    /// wide, quoted or text-only files no longer go to the incremental engine
    /// by shape.
    #[cfg(feature = "arrow")]
    #[test]
    fn select_engine_picks_the_columnar_engine_for_every_file_shape() {
        let profiler = AdaptiveProfiler::new();
        assert_eq!(profiler.select_engine(), InternalEngineType::Arrow);
    }

    /// Without a columnar engine to choose, every file goes to the incremental one.
    #[test]
    fn select_engine_without_a_columnar_engine_picks_the_incremental_one() {
        let profiler = AdaptiveProfiler::from_engines(IncrementalProfiler::new());
        assert_eq!(profiler.select_engine(), InternalEngineType::Incremental);
    }

    /// The columnar decode does not trim fields, so trimming stays on the
    /// incremental engine, and the report says so.
    #[cfg(feature = "arrow")]
    #[test]
    fn whitespace_trimming_runs_on_the_incremental_engine() -> Result<()> {
        let profiler = AdaptiveProfiler::new().csv_config(CsvParserConfig {
            trim_whitespace: true,
            ..Default::default()
        });
        assert_eq!(profiler.select_engine(), InternalEngineType::Incremental);

        let mut file = NamedTempFile::new()?;
        writeln!(file, "name,city")?;
        writeln!(file, " Alice , Rome ")?;
        file.flush()?;
        let report = profiler.analyze_file(file.path())?;
        assert_eq!(report.execution.engine.as_deref(), Some("incremental"));
        Ok(())
    }

    /// Default analysis on the adaptive profiler reports the columnar engine.
    #[cfg(feature = "arrow")]
    #[test]
    fn the_default_run_reports_the_columnar_engine() -> Result<()> {
        let mut file = NamedTempFile::new()?;
        writeln!(file, "a,b,c")?;
        writeln!(file, "1,2,3")?;
        file.flush()?;
        let report = AdaptiveProfiler::new().analyze_file(file.path())?;
        assert_eq!(report.execution.engine.as_deref(), Some("columnar"));
        Ok(())
    }
}
