//! Database connectivity and query profiling.
//!
//! Most callers use the [`dataprof` facade](https://docs.rs/dataprof).
//! Its `database` feature re-exports [`DatabaseConfig`],
//! [`DatabaseConnector`], [`create_connector`], and [`analyze_database`].
//! Enable `postgres`, `mysql`, or `sqlite` for the corresponding SQLx
//! backend, or `all-db` for all three.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![doc = include_str!("../README.md")]

pub(crate) use dataprof_core::DataProfilerError;
#[doc(hidden)]
pub use dataprof_core::ingested::CellTag;
use dataprof_core::ingested::{CellKind, IngestedCell, IngestedColumn, MissingReason};
use dataprof_core::{
    AnalysisOptions, DataSource, ExecutionMetadata, IsoQualityConfig, MetricPack, NativeType,
    QualityDimension, QueryEngine,
};
use dataprof_metrics::{
    DateTimeAccumulator, LexicalTally, TemporalPairTracker, TimelinessTallies, TimelinessWindow,
    analyze_declared_ingested_column,
};
use dataprof_runtime::{
    ProfileReport, ReportAssembler, RowCompletenessTracker, RowSignature, RowUniquenessTracker,
    mark_container_columns,
};

pub mod connection;
pub mod connectors;
pub mod query_columns;
pub mod security;

pub use connection::*;
pub use connectors::*;
pub use query_columns::QueryColumns;
pub use security::*;

/// Database configuration for connection strings and settings
#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub connection_string: String,
    pub batch_size: usize,
    pub max_connections: Option<u32>,
    pub connection_timeout: Option<std::time::Duration>,
    pub ssl_config: Option<SslConfig>,
    pub load_credentials_from_env: bool,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            connection_string: String::new(),
            batch_size: 10000,
            max_connections: Some(10),
            connection_timeout: Some(std::time::Duration::from_secs(30)),
            ssl_config: Some(SslConfig::default()),
            load_credentials_from_env: true,
        }
    }
}

/// Trait that all database connectors must implement
#[async_trait::async_trait]
pub trait DatabaseConnector: Send + Sync {
    /// Connect to the database
    async fn connect(&mut self) -> Result<(), DataProfilerError>;

    /// Disconnect from the database
    async fn disconnect(&mut self) -> Result<(), DataProfilerError>;

    /// Execute a query and get column data for profiling
    async fn profile_query(&mut self, query: &str) -> Result<QueryColumns, DataProfilerError>;

    /// Execute a query with streaming for large result sets
    async fn profile_query_streaming(
        &mut self,
        query: &str,
        batch_size: usize,
    ) -> Result<QueryColumns, DataProfilerError>;

    /// Get table schema information
    async fn get_table_schema(
        &mut self,
        table_name: &str,
    ) -> Result<Vec<String>, DataProfilerError>;

    /// Count total rows in table (for progress tracking)
    async fn count_table_rows(&mut self, table_name: &str) -> Result<u64, DataProfilerError>;

    /// Test connection
    async fn test_connection(&mut self) -> Result<bool, DataProfilerError>;
}

/// Factory function to create appropriate database connector
pub fn create_connector(
    mut config: DatabaseConfig,
) -> Result<Box<dyn DatabaseConnector>, DataProfilerError> {
    if config.load_credentials_from_env || config.connection_string.is_empty() {
        config = apply_environment_configuration(config)?;
    } else if let Some(ssl_config) = &config.ssl_config {
        // Without the environment, the TLS settings still apply: skipping
        // them left `SslConfig::production()` unenforced.
        let database_type = ConnectionInfo::parse(&config.connection_string)?
            .database_type()
            .to_string();
        config.connection_string =
            ssl_config.apply_to_connection_string(config.connection_string.clone(), &database_type);
    }

    let connection_str = config.connection_string.as_str();

    if connection_str.starts_with("postgresql://") || connection_str.starts_with("postgres://") {
        Ok(Box::new(connectors::postgres::PostgresConnector::new(
            config,
        )?))
    } else if connection_str.starts_with("mysql://") {
        Ok(Box::new(connectors::mysql::MySqlConnector::new(config)?))
    } else if connection_str.starts_with("sqlite:")
        || connection_str.ends_with(".db")
        || connection_str.ends_with(".sqlite")
        || connection_str == ":memory:"
    {
        Ok(Box::new(connectors::sqlite::SqliteConnector::new(config)?))
    } else {
        Err(DataProfilerError::DatabaseConfigError {
            message: format!(
                "Unsupported database connection string: {}. Supported: postgresql://, mysql://, sqlite://",
                connection_str
            ),
        })
    }
}

/// Apply environment configuration to database config
fn apply_environment_configuration(
    mut config: DatabaseConfig,
) -> Result<DatabaseConfig, DataProfilerError> {
    let database_type = if config.connection_string.is_empty() {
        if std::env::var("POSTGRES_URL").is_ok()
            || std::env::var("DATABASE_URL")
                .map(|url| url.starts_with("postgres"))
                .unwrap_or(false)
        {
            "postgresql".to_string()
        } else if std::env::var("MYSQL_URL").is_ok()
            || std::env::var("DATABASE_URL").is_ok_and(|url| url.starts_with("mysql"))
        {
            "mysql".to_string()
        } else {
            "postgresql".to_string()
        }
    } else {
        let conn_info = ConnectionInfo::parse(&config.connection_string)?;
        conn_info.database_type().to_string()
    };
    let database_type = database_type.as_str();

    if config.connection_string.is_empty() {
        // A configuration other than the default is the caller's choice, as
        // `SslConfig::production()` is: replacing it with the environment's
        // connected unverified.
        let requested = config
            .ssl_config
            .take()
            .filter(|ssl_config| *ssl_config != SslConfig::default());
        let (secure_connection_string, ssl_config) =
            security::load_secure_database_config_with_ssl(database_type, requested)?;
        config.connection_string = secure_connection_string;
        config.ssl_config = Some(ssl_config);
    } else {
        if let Some(ssl_config) = &config.ssl_config {
            config.connection_string = ssl_config
                .apply_to_connection_string(config.connection_string.clone(), database_type);
        }

        if config.load_credentials_from_env && database_type != "sqlite" {
            // Explicit SQLite targets are not credentials-bearing URLs. A
            // generic DATABASE_URL for another engine must not replace the
            // requested local path or strip its mode=ro/rwc options (#912).
            let credentials = DatabaseCredentials::from_environment(database_type);
            config.connection_string =
                credentials.apply_to_connection_string(&config.connection_string);
        }
    }

    Ok(config)
}

/// High-level function to analyze a database table or query.
pub async fn analyze_database(
    config: DatabaseConfig,
    query: &str,
    calculate_quality: bool,
    quality_dimensions: Option<Vec<QualityDimension>>,
) -> Result<ProfileReport, DataProfilerError> {
    let mut options = AnalysisOptions::default().with_quality_dimensions(quality_dimensions);
    if !calculate_quality {
        // Everything but quality, spelled as packs so the selection travels as
        // one value from here on.
        options = options.with_metric_packs(Some(
            MetricPack::all()
                .into_iter()
                .filter(|pack| *pack != MetricPack::Quality)
                .collect(),
        ));
    }
    analyze_database_with_options(config, query, &options).await
}

/// Analyze a database table or query, honouring the caller's full analysis
/// selection.
///
/// This is the entry point that carries metric packs, locale, reference date,
/// column projection, and semantic hints as well as quality dimensions, so a
/// query profile reports the analysis the caller asked for, matching every file
/// path.
pub async fn analyze_database_with_options(
    config: DatabaseConfig,
    query: &str,
    options: &AnalysisOptions,
) -> Result<ProfileReport, DataProfilerError> {
    // Value-driven hints require quality; check before connecting so nothing
    // is scanned when the caller disabled the quality pack.
    options
        .semantic_hints()
        .validate_quality_usage(options.include_quality())?;
    if config.batch_size == 0 {
        return Err(DataProfilerError::invalid_config(
            "database batch_size must be greater than zero",
            "Set batch_size to a positive number of rows.",
        ));
    }
    let mut connector = create_connector(config.clone())?;

    connector.connect().await?;

    let start = std::time::Instant::now();

    let final_query = if security::is_query(query) {
        security::validate_base_query(query)?
    } else {
        security::validate_sql_identifier(query)?;
        format!("SELECT * FROM {}", query)
    };

    let mut columns = connector
        .profile_query_streaming(&final_query, config.batch_size)
        .await?;

    connector.disconnect().await?;

    let query_engine = detect_query_engine(&config.connection_string);

    if columns.is_empty() {
        options.validate_unique_count_exact_limits(&[])?;
        options.validate_unique_keys(&[])?;
        let exec = ExecutionMetadata::new(0, 0, start.elapsed().as_millis())
            .with_engine(query_engine.to_string());
        let report = ReportAssembler::new(
            DataSource::Query {
                engine: query_engine.clone(),
                statement: query.to_string(),
                database: extract_database_name(&config.connection_string),
                execution_id: None,
            },
            exec,
        )
        .with_quality_data(columns.into_map())
        .with_analysis_options(options)
        .build();
        validate_semantic_hints(options, &report)?;
        return Ok(report);
    }

    // decode-audit: no-data — the empty-columns case returned early above, so
    // this default is only a guard; every column vec has the same length.
    let actual_rows_processed = columns.row_count();

    let available_columns = columns.names().map(str::to_string).collect::<Vec<_>>();
    if let Some(indices) = options.column_indices(&available_columns)? {
        let selected = indices
            .into_iter()
            .map(|index| available_columns[index].clone())
            .collect::<Vec<_>>();
        columns.retain_names(&selected);
    }

    // `columns` keeps the query's column order, so the report reports columns in
    // the order they were selected — the same source-order contract CSV, Parquet
    // and JSON honour.
    // The server's declared type, for the engines whose driver reports one
    // (#906). sqlx reads a SQLite column's declared type into a handful of
    // classes, and falls back to the first value's storage class for an
    // expression or a declaration it does not know (`DECIMAL(12,2)`), so what
    // it reports there is not a declaration and is left out.
    let type_system = match query_engine {
        QueryEngine::Postgres => Some(NativeType::POSTGRESQL),
        QueryEngine::MySql => Some(NativeType::MYSQL),
        _ => None,
    };
    // A JSON or array column whose values are all containers is reported as
    // nested, counts only, as Parquet, Arrow and the JSON readers report the
    // same data (#766).
    let column_profiles = mark_container_columns(
        columns
            .iter_cells()
            .zip(columns.type_names())
            .map(|((name, data), type_name)| {
                // A declared decimal is read as one, as an Arrow decimal is (#1268).
                let native_type = type_system
                    .zip(type_name)
                    .map(|(system, type_name)| NativeType::new(system, type_name));
                let mut profile =
                    analyze_declared_ingested_column(name, data, options, native_type);
                // Binary cells arrive as null placeholders (#645). A
                // declared PostgreSQL array also has no scalar encoding,
                // even if every row is SQL NULL.
                if type_name.is_some_and(|name| {
                    is_binary_type(name)
                        || (type_system == Some(NativeType::POSTGRESQL) && name.ends_with("[]"))
                }) {
                    profile.fingerprint = None;
                }
                profile
            })
            .collect(),
        &columns.container_counts(),
    );

    // The query result is row-aligned and holds every value, so complete
    // records can be counted directly rather than bounded from null totals.
    let mut completeness = RowCompletenessTracker::default();
    let aligned: Vec<IngestedColumn<'_>> = columns.iter_cells().map(|(_, data)| data).collect();
    completeness.observe_aligned_ingested_columns(&aligned, actual_rows_processed);
    let row_completeness = completeness.summary();

    // Duplicate rows over whole rows, through the signature the file engines
    // and in-memory inputs use. The sample scan the assembler would fall back
    // to cannot run here once a column is nested: its values are withheld
    // from value-level checks, and the columns no longer line up.
    let mut uniqueness =
        RowUniquenessTracker::with_exact_limit(options.duplicate_rows_exact_limit());
    let mut key_tracker = dataprof_runtime::CompositeKeyTracker::new(options);
    let (timeliness_window, timeliness_clock_mode) =
        TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date());
    let mut temporal_pairs = TemporalPairTracker::new(&options.semantic_hints().temporal_pairs);
    let projected_names: Vec<String> = columns.names().map(str::to_string).collect();
    temporal_pairs.register_columns(&projected_names);
    // Binary values still read as null (#645), so a key over them would skip
    // or merge rows that differ.
    for (name, type_name) in columns.names().zip(columns.type_names()) {
        if type_name.is_some_and(is_binary_type) {
            key_tracker.unsupported_field(name);
        }
    }
    let declared_decimals: Vec<bool> = columns
        .type_names()
        .map(|type_name| is_declared_decimal_column(type_system, type_name))
        .collect();
    if !aligned.is_empty() {
        let names: Vec<_> = columns.names().collect();
        for row_index in 0..actual_rows_processed {
            let mut signature = RowSignature::default();
            for (index, cells) in aligned.iter().enumerate() {
                let name = names[index];
                let cell = cells.get(row_index).unwrap_or_else(IngestedCell::absent);
                match cell {
                    IngestedCell::Present {
                        value,
                        kind: CellKind::Container,
                    } => {
                        signature.push_container_field(value);
                        key_tracker.unsupported_field(name);
                        if temporal_pairs.is_enabled() {
                            temporal_pairs.record_text(name, None);
                        }
                    }
                    IngestedCell::Present { value, .. } => {
                        signature.push_field(value);
                        if key_tracker.is_enabled() {
                            record_database_key_cell(
                                &mut key_tracker,
                                name,
                                Some(value),
                                declared_decimals[index],
                            );
                        }
                        if temporal_pairs.is_enabled() {
                            temporal_pairs.record_text(name, Some(value));
                        }
                    }
                    IngestedCell::Missing(MissingReason::Nan) => {
                        let raw = cells
                            .raw_values()
                            .get(row_index)
                            .map(String::as_str)
                            .unwrap_or("NaN");
                        signature.push_field(raw);
                        if key_tracker.is_enabled() {
                            record_database_key_cell(
                                &mut key_tracker,
                                name,
                                None,
                                declared_decimals[index],
                            );
                        }
                        if temporal_pairs.is_enabled() {
                            temporal_pairs.record_text(name, None);
                        }
                    }
                    IngestedCell::Missing(_) => {
                        signature.push_missing_field();
                        if key_tracker.is_enabled() {
                            record_database_key_cell(
                                &mut key_tracker,
                                name,
                                None,
                                declared_decimals[index],
                            );
                        }
                        if temporal_pairs.is_enabled() {
                            temporal_pairs.record_text(name, None);
                        }
                    }
                }
            }
            uniqueness.observe(signature.finish());
            key_tracker.finish_row();
            temporal_pairs.finish_row();
        }
    }

    let scan_time_ms = start.elapsed().as_millis();
    let num_columns = column_profiles.len();

    let execution = ExecutionMetadata::new(actual_rows_processed, num_columns, scan_time_ms)
        .with_engine(query_engine.to_string());

    let lexical_tallies = columns
        .iter_cells()
        .map(|(name, data)| (name.to_string(), LexicalTally::from_ingested_column(data)))
        .collect();
    let date_accumulators = columns
        .iter_cells()
        .map(|(name, data)| {
            let mut acc = DateTimeAccumulator::with_timeliness_window(timeliness_window);
            for cell in data.iter() {
                acc.update_cell(cell);
            }
            (name.to_string(), acc)
        })
        .collect();
    let timeliness_tallies = TimelinessTallies {
        columns: date_accumulators,
        pairs: temporal_pairs.finish(),
        clock_mode: timeliness_clock_mode,
        window: timeliness_window,
    };

    let report = ReportAssembler::new(
        DataSource::Query {
            engine: query_engine,
            statement: query.to_string(),
            database: extract_database_name(&config.connection_string),
            execution_id: None,
        },
        execution,
    )
    .columns(column_profiles)
    // Quality metrics look every column up by name and never iterate for
    // presentation, so dropping the order here costs nothing. Every row
    // stays, SQL NULL as `""`: the temporal-pair fallback compares two
    // columns only while their values line up row by row (#846 step 3
    // replaces this with the typed cells).
    .with_quality_data(columns.into_map())
    .with_lexical_tallies(lexical_tallies)
    .with_timeliness_tallies(timeliness_tallies)
    .with_row_completeness(row_completeness)
    .with_row_duplicates(uniqueness.summary())
    .with_composite_keys(key_tracker.summaries()?)
    .with_analysis_options(options)
    .build();
    validate_semantic_hints(options, &report)?;
    Ok(report)
}

/// Whether a database column's server-reported type declares an exact decimal
/// (`PostgreSQL NUMERIC`, `MySQL DECIMAL`), matching `analyze_declared_column`.
fn is_declared_decimal_column(type_system: Option<&str>, type_name: Option<&str>) -> bool {
    type_system
        .zip(type_name)
        .map(|(system, name)| NativeType::new(system, name))
        .is_some_and(|native| native.declares_decimal())
}

fn record_database_key_cell(
    key_tracker: &mut dataprof_runtime::CompositeKeyTracker,
    name: &str,
    value: Option<&str>,
    declared_decimal: bool,
) {
    if declared_decimal {
        key_tracker.decimal_text_field(name, value);
    } else {
        key_tracker.text_field(name, value);
    }
}

/// Reject semantic hints that could not bind to the profiled query result.
///
/// Matches `Profiler::validate_semantic_hints` on file routes: value-driven
/// hints require the Quality pack, every hinted name must exist in the
/// profiled columns, and no hint proven inert over the full result may pass
/// silently.
fn validate_semantic_hints(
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

/// Detect query engine from connection string
fn detect_query_engine(connection_string: &str) -> QueryEngine {
    let conn = connection_string.to_lowercase();
    if conn.starts_with("postgres") || conn.starts_with("postgresql") {
        QueryEngine::Postgres
    } else if conn.starts_with("mysql") || conn.starts_with("mariadb") {
        QueryEngine::MySql
    } else if conn.starts_with("sqlite") {
        QueryEngine::Sqlite
    } else {
        QueryEngine::Custom("unknown".to_string())
    }
}

/// Extract database name from connection string
fn extract_database_name(connection_string: &str) -> Option<String> {
    if let Some(pos) = connection_string.rfind('/') {
        let db_part = &connection_string[pos + 1..];
        let db_name = db_part.split('?').next().unwrap_or(db_part);
        if !db_name.is_empty() {
            return Some(db_name.to_string());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_connector_routes_sqlite_memory() {
        let config = DatabaseConfig {
            connection_string: "sqlite::memory:".to_string(),
            ..Default::default()
        };
        let connector = create_connector(config);
        assert!(
            connector.is_ok(),
            "sqlite::memory: must route to SqliteConnector"
        );
    }

    #[test]
    fn declared_database_decimals_keep_distinct_digits_in_composite_keys() {
        let options =
            AnalysisOptions::default().with_unique_keys(vec![vec!["v".into(), "k".into()]]);
        let cases = [
            (
                "PostgreSQL NUMERIC",
                Some(NativeType::POSTGRESQL),
                Some("NUMERIC"),
                2,
                0,
            ),
            (
                "MySQL DECIMAL",
                Some(NativeType::MYSQL),
                Some("DECIMAL"),
                2,
                0,
            ),
            (
                "PostgreSQL FLOAT8",
                Some(NativeType::POSTGRESQL),
                Some("FLOAT8"),
                1,
                1,
            ),
            ("SQLite undeclared", None, Some("NUMERIC"), 1, 1),
        ];
        let mut wrong = Vec::new();
        for (label, system, type_name, distinct, repeated) in cases {
            let declared = is_declared_decimal_column(system, type_name);
            let mut tracker = dataprof_runtime::CompositeKeyTracker::new(&options);
            for (v, k) in [("0.1", "x"), ("0.10000000000000001", "x")] {
                record_database_key_cell(&mut tracker, "v", Some(v), declared);
                record_database_key_cell(&mut tracker, "k", Some(k), false);
                tracker.finish_row();
            }
            let summary = &tracker.summaries().unwrap()[0];
            if (summary.distinct_keys, summary.repeated_rows) != (distinct, repeated) {
                wrong.push(format!(
                    "{label}: expected ({distinct}, {repeated}), got ({}, {})",
                    summary.distinct_keys, summary.repeated_rows
                ));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }
}

/// Compiles the README examples as doctests, without showing the README twice.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;
