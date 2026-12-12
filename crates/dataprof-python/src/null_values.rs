use std::sync::Arc;

use dataprof::NullValues;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyByteArray, PyBytes, PyDict, PyMemoryView, PySequence, PyString, PyType};

/// Immutable null vocabulary. A sequence passed to null_values uses add().
#[pyclass(name = "NullValues", module = "dataprof", frozen, from_py_object)]
#[derive(Clone)]
pub(crate) struct PyNullValues {
    pub(crate) inner: NullValues,
    repr: Arc<str>,
}

#[pymethods]
impl PyNullValues {
    /// Extend the common markers.
    #[classmethod]
    fn add(_cls: &Bound<'_, PyType>, tokens: &Bound<'_, PyAny>) -> PyResult<Self> {
        Self::from_tokens(tokens, true)
    }

    /// Keep only these markers and typed missing values.
    #[classmethod]
    fn replace(_cls: &Bound<'_, PyType>, tokens: &Bound<'_, PyAny>) -> PyResult<Self> {
        Self::from_tokens(tokens, false)
    }

    /// Keep every present string, including blanks.
    #[classmethod]
    fn typed_only(_cls: &Bound<'_, PyType>) -> Self {
        Self {
            inner: NullValues::typed_only(),
            repr: "NullValues.typed_only()".into(),
        }
    }

    fn __repr__(&self) -> &str {
        &self.repr
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl PyNullValues {
    fn validated(inner: NullValues, repr: String) -> PyResult<Self> {
        inner
            .validate()
            .map_err(|e| PyValueError::new_err(format!("null_values: {e}")))?;
        Ok(Self {
            inner,
            repr: repr.into(),
        })
    }

    fn from_tokens(value: &Bound<'_, PyAny>, add: bool) -> PyResult<Self> {
        let invalid = || {
            PyTypeError::new_err("null_values tokens must be a sequence of strings, e.g. ['ND']")
        };
        if !value.is_instance_of::<PySequence>()
            || value.is_instance_of::<PyString>()
            || value.is_instance_of::<PyMemoryView>()
            || value.is_instance_of::<PyBytes>()
            || value.is_instance_of::<PyByteArray>()
        {
            return Err(invalid());
        }
        let tokens = value.extract::<Vec<String>>().map_err(|_| invalid())?;
        if add {
            Self::validated(
                NullValues::add(&tokens),
                format!("NullValues.add({tokens:?})"),
            )
        } else {
            Self::validated(
                NullValues::replace(tokens.iter().map(String::as_str)),
                format!("NullValues.replace({tokens:?})"),
            )
        }
    }

    fn rule(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(rule) = value.cast::<Self>() {
            Ok(rule.get().clone())
        } else {
            Self::from_tokens(value, true)
        }
    }

    pub(crate) fn parse(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let Ok(columns) = value.cast::<PyDict>() else {
            return Self::rule(value);
        };
        let mut entries = Vec::with_capacity(columns.len());
        let mut labels = Vec::with_capacity(columns.len());
        for (key, value) in columns {
            let name = key
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("null_values column names must be strings"))?;
            let rule = Self::rule(&value)?;
            labels.push(format!("{name:?}: {}", rule.repr));
            entries.push((name, rule.inner));
        }
        Self::validated(
            NullValues::from_columns(entries),
            format!("{{{}}}", labels.join(", ")),
        )
    }
}
