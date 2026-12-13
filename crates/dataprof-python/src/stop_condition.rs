use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use dataprof::StopCondition;

/// Python-friendly wrapper for composable stop conditions.
///
/// Use static constructors to create a condition, then combine with
/// `|` (any) or `&` (all) operators:
///
/// ```text
/// stop = StopCondition.max_rows(10000) | StopCondition.max_bytes(50_000_000)
/// ```
#[pyclass(name = "StopCondition", from_py_object)]
#[derive(Clone)]
pub struct PyStopCondition {
    pub(crate) inner: StopCondition,
}

impl PyStopCondition {
    pub(crate) fn into_inner(self) -> StopCondition {
        self.inner
    }
}

/// The error for a stop condition removed with the incremental CSV engine, the
/// only engine that evaluated it.
fn removed(name: &str) -> PyErr {
    PyValueError::new_err(format!(
        "StopCondition.{name}() was removed in 0.16 with the incremental CSV engine, \
         the only engine that evaluated it. Use StopCondition.max_rows(n) or \
         StopCondition.max_bytes(n), alone or combined with | and &."
    ))
}

#[pymethods]
impl PyStopCondition {
    /// Internal adapter for routes that can enforce a row cap only.
    fn _memory_row_limit(&self) -> PyResult<Option<u64>> {
        if !self.inner.is_row_limit_only() {
            return Err(PyValueError::new_err(
                "In-memory sources support only row-limit stop conditions. Use a file for other stop conditions.",
            ));
        }
        Ok(self.inner.max_rows())
    }

    /// Stop after processing this many rows.
    ///
    #[staticmethod]
    #[pyo3(signature = (n))]
    fn max_rows(n: &Bound<'_, PyAny>) -> PyResult<Self> {
        let n = crate::count_arg::require_nonzero_u64(n, "n")?;
        Ok(Self {
            inner: StopCondition::MaxRows(n),
        })
    }

    /// Stop after consuming this many bytes.
    ///
    /// The budget is checked after each batch of rows the CSV reader decodes.
    /// Reported bytes include headers, so consumption can exceed the requested
    /// value by up to one batch.
    #[staticmethod]
    #[pyo3(signature = (n))]
    fn max_bytes(n: &Bound<'_, PyAny>) -> PyResult<Self> {
        let n = crate::count_arg::require_nonzero_u64(n, "n")?;
        Ok(Self {
            inner: StopCondition::MaxBytes(n),
        })
    }

    /// Removed in 0.16: raises `ValueError`.
    #[staticmethod]
    #[pyo3(signature = (consecutive_stable_rows))]
    fn schema_stable(consecutive_stable_rows: &Bound<'_, PyAny>) -> PyResult<Self> {
        let _ = consecutive_stable_rows;
        Err(removed("schema_stable"))
    }

    /// Removed in 0.16: raises `ValueError`.
    #[staticmethod]
    #[pyo3(signature = (threshold))]
    fn confidence_threshold(threshold: &Bound<'_, PyAny>) -> PyResult<Self> {
        let _ = threshold;
        Err(removed("confidence_threshold"))
    }

    /// Removed in 0.16: raises `ValueError`.
    #[staticmethod]
    #[pyo3(signature = (threshold))]
    fn memory_pressure(threshold: &Bound<'_, PyAny>) -> PyResult<Self> {
        let _ = threshold;
        Err(removed("memory_pressure"))
    }

    /// Never stop early — process the entire stream.
    #[staticmethod]
    fn never() -> Self {
        Self {
            inner: StopCondition::Never,
        }
    }

    /// Removed in 0.16: raises `ValueError`.
    #[staticmethod]
    fn schema_inference() -> PyResult<Self> {
        Err(removed("schema_inference"))
    }

    /// Removed in 0.16: raises `ValueError`.
    #[staticmethod]
    fn quality_sample() -> PyResult<Self> {
        Err(removed("quality_sample"))
    }

    /// Combine with OR — stop when **either** condition triggers.
    fn __or__(&self, other: &PyStopCondition) -> Self {
        // Flatten nested Any conditions for cleaner composition
        let mut conditions = Vec::new();
        match &self.inner {
            StopCondition::Any(v) => conditions.extend(v.clone()),
            c => conditions.push(c.clone()),
        }
        match &other.inner {
            StopCondition::Any(v) => conditions.extend(v.clone()),
            c => conditions.push(c.clone()),
        }
        Self {
            inner: StopCondition::Any(conditions),
        }
    }

    /// Combine with AND — stop when **both** conditions have triggered.
    fn __and__(&self, other: &PyStopCondition) -> Self {
        // Flatten nested All conditions for cleaner composition
        let mut conditions = Vec::new();
        match &self.inner {
            StopCondition::All(v) => conditions.extend(v.clone()),
            c => conditions.push(c.clone()),
        }
        match &other.inner {
            StopCondition::All(v) => conditions.extend(v.clone()),
            c => conditions.push(c.clone()),
        }
        Self {
            inner: StopCondition::All(conditions),
        }
    }

    fn __repr__(&self) -> String {
        format!("StopCondition({:?})", self.inner)
    }
}
