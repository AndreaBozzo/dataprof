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
mod flat_summary;
mod null_values;
mod policy;
pub mod progress;
pub mod stop_condition;
pub mod types;

// Re-exports for module registration
pub use analysis::{analyze_bytes, analyze_file};
pub use arrow_export::{profile_arrow, profile_dataframe};
pub use arrow_stream::profile_arrow_iterable;
pub use columns::profile_columns;
pub use config::PyProfilerConfig;
pub use flat_summary::PyFlatSummary;
pub use policy::{PyQualityPolicy, policy_file_keywords};
pub use progress::PyProgressEvent;
pub use stop_condition::PyStopCondition;
pub use types::{
    PyColumnProfile, PyDataQualityMetrics, PyProfileReport, finding_codes, report_delta_json,
};

use pyo3::prelude::*;
use pyo3::types::PyModule;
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

    // Configuration
    m.add_class::<null_values::PyNullValues>()?;
    m.add_class::<PyProfilerConfig>()?;

    // Quality policy
    m.add_class::<PyQualityPolicy>()?;
    m.add_function(wrap_pyfunction!(policy_file_keywords, m)?)?;
    m.add_function(wrap_pyfunction!(types::_starter_date_forms, m)?)?;

    // Result types
    m.add_class::<PyProfileReport>()?;
    m.add_class::<PyFlatSummary>()?;
    m.add_class::<PyColumnProfile>()?;
    m.add_class::<PyDataQualityMetrics>()?;

    // Stop conditions and progress
    m.add_class::<PyStopCondition>()?;
    m.add_class::<PyProgressEvent>()?;

    // Core analysis
    m.add_function(wrap_pyfunction!(analyze_file, m)?)?;
    m.add_function(wrap_pyfunction!(analysis::analyze_parquet_parts, m)?)?;
    m.add_function(wrap_pyfunction!(analyze_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(report_delta_json, m)?)?;
    m.add_function(wrap_pyfunction!(finding_codes, m)?)?;

    // DataFrame/Arrow profiling
    m.add_function(wrap_pyfunction!(profile_dataframe, m)?)?;
    m.add_function(wrap_pyfunction!(profile_arrow, m)?)?;
    m.add_function(wrap_pyfunction!(profile_arrow_iterable, m)?)?;

    // Dependency-free columnar profiling (dict, list-of-dicts, decoded bytes)
    m.add_function(wrap_pyfunction!(profile_columns, m)?)?;

    Ok(())
}

// The rules build.rs uses to decide whether a git answer describes this build.
#[cfg(test)]
#[path = "../build_identity.rs"]
mod build_identity;
