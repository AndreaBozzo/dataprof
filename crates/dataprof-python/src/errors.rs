//! Mapping profiling errors onto Python exceptions, and the semantic-hint check
//! of the Python container route, which builds its report without `Profiler`.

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
///   * malformed CSV, JSON, Arrow or Parquet data → `ValueError`
///   * a missing file → `FileNotFoundError`
///   * permission / other I/O trouble → `PermissionError` / `IOError`
///   * everything else → `RuntimeError`
///
/// Keep the suggestion from the error's display text and the existing
/// "Analysis failed" prefix for Arrow and Parquet diagnostics.
///
/// Any retained cause chain (see `DataProfilerError`'s `ErrorSource`) is
/// attached as the exception's `__cause__`, so `raise ... from ...` context
/// shows the originating decoder or OS error in the traceback instead of it
/// being visible only from Rust.
pub(crate) fn analysis_error_to_py(err: &DataProfilerError) -> PyErr {
    with_cause(analysis_error_to_py_uncaused(err), err)
}

/// A Python exception the shared batch entry can carry: raised by a producer
/// as it is, or mapped from a profiling error.
pub(crate) struct BatchFault(pub(crate) PyErr);

impl From<DataProfilerError> for BatchFault {
    fn from(error: DataProfilerError) -> Self {
        Self(analysis_error_to_py(&error))
    }
}

impl From<PyErr> for BatchFault {
    fn from(error: PyErr) -> Self {
        Self(error)
    }
}

// The Arrow import paths have their own context before the original Arrow
// diagnostic. Keep that wording while retaining the same source chain.
pub(crate) fn arrow_error_to_py(err: impl Into<DataProfilerError>, context: &str) -> PyErr {
    let err = err.into();
    match &err {
        DataProfilerError::ArrowError { message, .. } => {
            with_cause(PyValueError::new_err(format!("{context}{message}")), &err)
        }
        _ => analysis_error_to_py(&err),
    }
}

fn with_cause(py_err: PyErr, err: &DataProfilerError) -> PyErr {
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
        | DataProfilerError::UnsupportedFormat { .. } => PyValueError::new_err(message),
        DataProfilerError::ArrowError { .. } | DataProfilerError::ParquetError { .. } => {
            PyValueError::new_err(format!("Analysis failed: {message}"))
        }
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
        _ => PyRuntimeError::new_err(format!("Analysis failed: {message}")),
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
