//! PyO3 bindings for the `dataprof` Python package.
//!
//! The extension exposes [`analyze_file`], [`profile_columns`], and
//! [`profile_arrow`], and wraps reports in [`PyProfileReport`]. No facade
//! feature re-exports these bindings. Use the
//! [`dataprof` facade](https://docs.rs/dataprof) from Rust and the
//! [Python guide](https://github.com/AndreaBozzo/dataprof/blob/HEAD/docs/python/README.md)
//! when using the installed Python package.

#![allow(clippy::useless_conversion)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod analysis;
pub mod arrow_export;
mod arrow_stream;
pub mod columns;
pub mod config;
mod count_arg;
pub mod errors;
mod null_values;
pub mod partial;
pub mod progress;
pub mod sampling;
pub mod stop_condition;
pub mod types;

#[cfg(all(feature = "python-async", feature = "database"))]
pub mod database_async;

#[cfg(all(feature = "python-async", feature = "async-streaming"))]
pub mod async_streaming;

// Re-exports for module registration
pub use analysis::{analyze_file, list_patterns, profile_parquet_bytes};
pub use arrow_export::{
    PyRecordBatch, analyze_csv_to_arrow, analyze_parquet_to_arrow, profile_arrow, profile_dataframe,
};
pub use columns::profile_columns;
pub use config::PyProfilerConfig;
pub use partial::{
    PyRowCountEstimate, PySchemaResult, PyStructureColumnSummary, PyStructureReport,
    analyze_structure, infer_schema, quick_row_count,
};
pub use progress::PyProgressEvent;
pub use sampling::PySamplingStrategy;
pub use stop_condition::PyStopCondition;
pub use types::{
    PyColumnProfile, PyDataQualityMetrics, PyProfileReport, decode_null_tokens_json, finding_codes,
    findings_from_input_json, report_delta_json, summary_unlisted_components,
};

use pyo3::prelude::*;
use pyo3::types::{PyDict, PyModule};
use pyo3::wrap_pyfunction;

/// Python module definition
#[pymodule]
#[pyo3(name = "_dataprof")]
pub fn dataprof(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Version
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;

    // The commit and dirty flag `build.rs` read from git, recorded once so
    // every report this module produces names the build. Exposed as the
    // runtime holds them, so capabilities() and the reports cannot disagree.
    // Empty means unknown; build.rs always sets both.
    let commit = env!("DATAPROF_BUILD_COMMIT");
    dataprof_runtime::record_build_identity(
        (!commit.is_empty()).then_some(commit),
        match env!("DATAPROF_BUILD_DIRTY") {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        },
    );
    let generator = dataprof_runtime::ReportGenerator::current();
    m.add("_build_commit", generator.commit)?;
    m.add("_build_dirty", generator.dirty)?;

    // Private build metadata consumed by the public Python capabilities()
    // snapshot. Keep this side-effect free: it reports compile-time flags only.
    let compiled_capabilities = PyDict::new(m.py());
    compiled_capabilities.set_item(
        "async_streaming",
        cfg!(all(feature = "python-async", feature = "async-streaming")),
    )?;
    compiled_capabilities.set_item("parquet_async", cfg!(feature = "parquet-async"))?;
    compiled_capabilities.set_item(
        "database",
        cfg!(all(feature = "python-async", feature = "database")),
    )?;
    compiled_capabilities.set_item(
        "postgres",
        cfg!(all(feature = "python-async", feature = "postgres")),
    )?;
    compiled_capabilities.set_item(
        "mysql",
        cfg!(all(feature = "python-async", feature = "mysql")),
    )?;
    compiled_capabilities.set_item(
        "sqlite",
        cfg!(all(feature = "python-async", feature = "sqlite")),
    )?;
    m.add("_compiled_capabilities", compiled_capabilities)?;

    // Configuration
    m.add_class::<null_values::PyNullValues>()?;
    m.add_class::<PyProfilerConfig>()?;

    // Result types
    m.add_class::<PyProfileReport>()?;
    m.add_class::<PyColumnProfile>()?;
    m.add_class::<PyDataQualityMetrics>()?;

    // Arrow interop
    m.add_class::<PyRecordBatch>()?;

    // Partial analysis types
    m.add_class::<PySchemaResult>()?;
    m.add_class::<PyRowCountEstimate>()?;
    m.add_class::<PyStructureReport>()?;
    m.add_class::<PyStructureColumnSummary>()?;

    // Sampling, stop conditions, and progress
    m.add_class::<PySamplingStrategy>()?;
    m.add_class::<PyStopCondition>()?;
    m.add_class::<PyProgressEvent>()?;

    // Core analysis
    m.add_function(wrap_pyfunction!(analyze_file, m)?)?;
    m.add_function(wrap_pyfunction!(profile_parquet_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(list_patterns, m)?)?;
    m.add_function(wrap_pyfunction!(analysis::decode_csv_text, m)?)?;
    m.add_function(wrap_pyfunction!(analysis::detect_csv_delimiter, m)?)?;
    m.add_function(wrap_pyfunction!(analysis::jsonl_line_error, m)?)?;
    m.add_function(wrap_pyfunction!(report_delta_json, m)?)?;
    m.add_function(wrap_pyfunction!(decode_null_tokens_json, m)?)?;
    m.add_function(wrap_pyfunction!(findings_from_input_json, m)?)?;
    m.add_function(wrap_pyfunction!(finding_codes, m)?)?;
    m.add_function(wrap_pyfunction!(summary_unlisted_components, m)?)?;

    // DataFrame/Arrow profiling
    m.add_function(wrap_pyfunction!(profile_dataframe, m)?)?;
    m.add_function(wrap_pyfunction!(profile_arrow, m)?)?;

    // Dependency-free columnar profiling (dict, list-of-dicts, decoded bytes)
    m.add_function(wrap_pyfunction!(profile_columns, m)?)?;

    // Arrow export
    m.add_function(wrap_pyfunction!(analyze_csv_to_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(analyze_parquet_to_arrow, m)?)?;

    // Partial analysis
    m.add_function(wrap_pyfunction!(infer_schema, m)?)?;
    m.add_function(wrap_pyfunction!(quick_row_count, m)?)?;
    m.add_function(wrap_pyfunction!(analyze_structure, m)?)?;

    // Async database functions (feature-gated)
    #[cfg(all(feature = "python-async", feature = "database"))]
    {
        m.add_function(wrap_pyfunction!(database_async::analyze_database_async, m)?)?;
        m.add_function(wrap_pyfunction!(database_async::test_connection_async, m)?)?;
        m.add_function(wrap_pyfunction!(database_async::get_table_schema_async, m)?)?;
        m.add_function(wrap_pyfunction!(database_async::count_table_rows_async, m)?)?;
    }

    // Async streaming functions (feature-gated)
    #[cfg(all(feature = "python-async", feature = "async-streaming"))]
    {
        m.add_function(wrap_pyfunction!(async_streaming::profile_bytes_async, m)?)?;
        m.add_function(wrap_pyfunction!(async_streaming::profile_file_async, m)?)?;
        m.add_function(wrap_pyfunction!(async_streaming::profile_url_async, m)?)?;
        m.add_function(wrap_pyfunction!(
            async_streaming::infer_schema_stream_async,
            m
        )?)?;
        m.add_function(wrap_pyfunction!(
            async_streaming::quick_row_count_stream_async,
            m
        )?)?;
    }

    Ok(())
}

// The rules build.rs uses to decide whether a git answer describes this build.
#[cfg(test)]
#[path = "../build_identity.rs"]
mod build_identity;
