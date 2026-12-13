//! Mapping profiling errors onto Python exceptions, and the shared semantic-hint
//! validation used by the in-memory (DataFrame/Arrow) entry points.
//!
//! The file-based entry points go through `dataprof::Profiler`, which already
//! validates hints and returns a typed error; the DataFrame paths build a report
//! directly, so they call the internal `validate_report_hints` helper to get
//! the same contract.

use pyo3::exceptions::{
    PyFileNotFoundError, PyIOError, PyPermissionError, PyRuntimeError, PyValueError,
};
use pyo3::prelude::*;

use dataprof::{DataProfilerError, ProfileReport, SemanticHints};

/// Map a profiling error to the most appropriate Python exception.
///
/// The category drives the exception type so callers can `except` on the
/// idiomatic Python class instead of string-matching a `RuntimeError`:
///   * bad user input (config, semantic hints, or unsupported format) → `ValueError`
///   * malformed data — CSV *and* JSON alike → `ValueError`
///   * a missing file → `FileNotFoundError`
///   * permission / other I/O trouble → `PermissionError` / `IOError`
///   * everything else → `RuntimeError`
///
/// The `DataProfilerError` `Display` already carries the actionable suggestion,
/// so the message is passed through verbatim rather than re-wrapped.
///
/// Any retained cause chain (see `DataProfilerError`'s `ErrorSource`) is
/// attached as the exception's `__cause__`, so `raise ... from ...` context
/// shows the originating decoder or OS error in the traceback instead of it
/// being visible only from Rust.
pub(crate) fn analysis_error_to_py(err: &DataProfilerError) -> PyErr {
    let py_err = analysis_error_to_py_uncaused(err);
    match rust_cause_chain(err) {
        Some(cause) => Python::attach(|py| {
            py_err.set_cause(py, Some(cause));
            py_err
        }),
        None => py_err,
    }
}

/// Build the `__cause__` for a profiling error from its retained source chain.
///
/// Each link becomes its own exception so a multi-level chain stays visible in
/// the traceback rather than being flattened into one message. Returns `None`
/// when nothing was retained, which keeps "no cause recorded" distinct from
/// "cause recorded but empty".
fn rust_cause_chain(err: &DataProfilerError) -> Option<PyErr> {
    let mut messages = Vec::new();
    let mut current = std::error::Error::source(err);
    while let Some(source) = current {
        let text = source.to_string();
        if messages.last() != Some(&text) {
            messages.push(text);
        }
        current = retained_source(source);
    }
    if messages.is_empty() {
        return None;
    }

    // Built innermost-first so the outermost cause is the error directly
    // beneath the profiling error, matching how Python renders chained causes.
    let mut cause: Option<PyErr> = None;
    for message in messages.into_iter().rev() {
        let link = PyRuntimeError::new_err(message);
        if let Some(inner) = cause.take() {
            Python::attach(|py| link.set_cause(py, Some(inner)));
        }
        cause = Some(link);
    }
    cause
}

/// Follow concrete I/O wrappers too: `io::Error` can skip its boxed error.
fn retained_source<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a (dyn std::error::Error + 'static)> {
    if let Some(io) = error.downcast_ref::<std::io::Error>()
        && let Some(inner) = io.get_ref()
    {
        return Some(inner);
    }
    error.source()
}

fn analysis_error_to_py_uncaused(err: &DataProfilerError) -> PyErr {
    let message = err.to_string();
    match err {
        DataProfilerError::InvalidSemanticHint { .. }
        | DataProfilerError::InvalidConfiguration { .. }
        | DataProfilerError::DuplicateColumnName { .. }
        | DataProfilerError::JsonParsingError { .. }
        | DataProfilerError::CsvParsingError { .. }
        | DataProfilerError::EncodingError { .. }
        | DataProfilerError::BinaryInput { .. }
        | DataProfilerError::UnsupportedFormat { .. }
        | DataProfilerError::DatabaseConfigError { .. } => PyValueError::new_err(message),
        DataProfilerError::FileNotFound { .. } => PyFileNotFoundError::new_err(message),
        DataProfilerError::IoError { source, .. } => {
            let is_directory = source
                .as_deref()
                .and_then(|error| error.downcast_ref::<std::io::Error>())
                .is_some_and(|error| error.kind() == std::io::ErrorKind::IsADirectory);
            if !is_directory && message.to_ascii_lowercase().contains("permission denied") {
                PyPermissionError::new_err(message)
            } else {
                PyIOError::new_err(message)
            }
        }
        DataProfilerError::DatabaseConnectionError { .. } => {
            PyIOError::new_err(format!("Analysis failed: {message}"))
        }
        _ => PyRuntimeError::new_err(format!("Analysis failed: {message}")),
    }
}

/// Map an analyzer error (an `anyhow::Error` that usually wraps a
/// [`DataProfilerError`]) onto a Python exception.
///
/// The columnar analyzers return `anyhow::Result`, which would otherwise
/// flatten every failure into a `RuntimeError`. Recovering the typed error
/// keeps input problems — notably duplicate column names — as `ValueError`, so
/// the Arrow/Parquet input paths agree with the CSV and dict/list paths.
pub(crate) fn analyzer_error_to_py(err: anyhow::Error) -> PyErr {
    match err.downcast::<DataProfilerError>() {
        Ok(typed) => analysis_error_to_py(&typed),
        Err(other) => PyRuntimeError::new_err(format!("Analysis failed: {other}")),
    }
}

/// Enforce the semantic-hint contract against a freshly built report: every
/// hinted column must exist, and no hint may be proven inert over the full data.
pub(crate) fn validate_report_hints(
    report: &ProfileReport,
    hints: &SemanticHints,
    quality_requested: bool,
) -> PyResult<()> {
    if hints.is_empty() {
        return Ok(());
    }
    hints
        .validate_quality_usage(quality_requested)
        .map_err(|e| analysis_error_to_py(&e))?;
    let names: Vec<&str> = report
        .column_profiles
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    hints
        .validate_names(&names)
        .map_err(|e| analysis_error_to_py(&e))?;
    hints
        .validate_bindings(&report.semantic_hint_bindings)
        .map_err(|e| analysis_error_to_py(&e))?;
    Ok(())
}
