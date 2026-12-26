use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::path::Path;

use super::config::PyProfilerConfig;
use super::errors::analysis_error_to_py;
use super::types::PyProfileReport;

/// Analyze a file and return a full profile report.
///
/// Format is auto-detected from the file extension unless overridden
/// via `config.format`. Supports CSV, JSON, JSONL, and Parquet.
///
/// The GIL is released during profiling so that progress callbacks
/// (which re-acquire the GIL) can execute on the profiling thread.
#[pyfunction]
#[pyo3(signature = (path, config=None, *, null_values=None))]
pub fn analyze_file(
    py: Python<'_>,
    path: &str,
    config: Option<PyProfilerConfig>,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<PyProfileReport> {
    let profiler = PyProfilerConfig::resolve(config, null_values)?.to_profiler();

    let path = path.to_string();
    let report = py
        .detach(|| profiler.analyze_file(Path::new(&path)))
        .map_err(|e| analysis_error_to_py(&e))?;

    Ok(PyProfileReport::new(report))
}

#[pyfunction]
pub fn analyze_parquet_parts(
    py: Python<'_>,
    paths: Vec<std::path::PathBuf>,
    config: &PyProfilerConfig,
) -> PyResult<PyProfileReport> {
    let profiler = config.to_profiler();
    py.detach(|| profiler.analyze_parquet_parts(&paths))
        .map(PyProfileReport::new)
        .map_err(|e| analysis_error_to_py(&e))
}

/// Keep the immutable Python buffer alive while Rust profiles it without the GIL.
#[pyfunction]
pub fn analyze_bytes(
    py: Python<'_>,
    data: pyo3::pybacked::PyBackedBytes,
    name: &str,
    config: &PyProfilerConfig,
) -> PyResult<PyProfileReport> {
    let format = config
        .format_override
        .clone()
        .ok_or_else(|| PyValueError::new_err("bytes input requires format"))?;
    let profiler = config.to_profiler();
    py.detach(|| profiler.analyze_bytes(data, format, name))
        .map(PyProfileReport::new)
        .map_err(|e| analysis_error_to_py(&e))
}
