//! Python objects to the runtime's policy reader, and back (#1404).
//!
//! Only conversion happens here: which keys exist, what each accepts and how
//! an error reads belong to `dataprof_runtime::policy_document`.

use std::cell::Cell;

use dataprof::PolicyDocument;
use dataprof_runtime::PolicyDocumentError;
use dataprof_runtime::policy_document::{
    MAX_DEPTH, PolicyKey, PolicyNumber, PolicyValue, policy_fields,
};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{
    PyBool, PyByteArray, PyBytes, PyDict, PyFloat, PyInt, PyList, PyMapping, PySequence, PyString,
};

/// The policy behind `ProfileReport.check()`, read from its keywords.
#[pyclass(name = "QualityPolicy", frozen)]
pub struct PyQualityPolicy {
    pub(crate) document: PolicyDocument,
}

#[pymethods]
impl PyQualityPolicy {
    /// Read `check()` keywords. Raises `_PolicyFieldError`, which carries the
    /// key, for a value its rule refuses. A policy without a requirement is
    /// left to [`require_rules`](Self::require_rules).
    #[new]
    pub(crate) fn new(keywords: &Bound<'_, PyDict>) -> PyResult<Self> {
        let depth = Cell::new(0);
        let fields = keywords
            .iter()
            .map(|(key, value)| Ok((key.extract()?, policy_value(&value, &depth)?)))
            .collect::<PyResult<Vec<(String, PolicyValue)>>>()?;
        let document =
            PolicyDocument::from_fields(&fields).map_err(|e| policy_error(keywords.py(), &e))?;
        Ok(Self { document })
    }

    /// Raise `ValueError` when the policy states no requirement.
    fn require_rules(&self) -> PyResult<()> {
        self.document
            .policy()
            .validate()
            .map_err(|e| PyValueError::new_err(e.to_string()))
    }

    /// Whether evaluating without a baseline is refused.
    #[getter]
    fn needs_baseline(&self) -> bool {
        self.document.needs_baseline()
    }

    /// The column groups a profile has to count for `unique_columns`.
    #[getter]
    fn unique_keys(&self) -> Vec<Vec<String>> {
        self.document
            .policy()
            .unique_key_groups()
            .map(<[String]>::to_vec)
            .collect()
    }

    /// Single columns named in `unique_columns` for the whole table.
    #[getter]
    fn unique_columns(&self) -> Vec<String> {
        self.document
            .policy()
            .unique_column_names()
            .map(str::to_owned)
            .collect()
    }

    /// The columns and minimum caps a profile needs for `allowed_values` and
    /// `forbid_new_values`.
    #[getter]
    fn value_counts(&self) -> std::collections::BTreeMap<String, usize> {
        self.document.policy().value_counts_requirements()
    }

    #[getter]
    fn value_bounds(&self) -> std::collections::BTreeMap<String, dataprof::ValueBounds> {
        self.document.policy().value_bounds_requirements()
    }

    #[getter]
    fn group_value_bounds(&self) -> std::collections::BTreeMap<String, dataprof::ValueBounds> {
        self.document.policy().group_value_bounds_requirements()
    }
}

/// The keys of a policy file as `check()` keywords. `file` names it in errors.
/// Decimals come back as `Decimal`, so a value bound keeps its digits.
#[pyfunction]
pub fn policy_file_keywords<'py>(
    py: Python<'py>,
    document: &[u8],
    file: &str,
) -> PyResult<Bound<'py, PyDict>> {
    let keywords = PyDict::new(py);
    for (key, value) in
        policy_fields(document, Some(file)).map_err(|e| PyValueError::new_err(e.to_string()))?
    {
        keywords.set_item(key, python_value(py, &value)?)?;
    }
    Ok(keywords)
}

fn policy_error(py: Python<'_>, error: &PolicyDocumentError) -> PyErr {
    let message = error.to_string();
    let Some(key) = error.key() else {
        return PyValueError::new_err(message);
    };
    py.import("dataprof._gate")
        .and_then(|module| module.getattr("_PolicyFieldError"))
        .and_then(|class| class.call1((key, message)))
        .map_or_else(|error| error, PyErr::from_value)
}

fn python_value<'py>(py: Python<'py>, value: &PolicyValue) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        PolicyValue::Null => py.None().into_bound(py),
        PolicyValue::Bool(value) => PyBool::new(py, *value).to_owned().into_any(),
        PolicyValue::Number(number) => {
            let text = number.written().unwrap_or_default();
            match text.parse::<i128>() {
                Ok(integer) => integer.into_pyobject(py)?.into_any(),
                Err(_) => decimal_type(py)?.call1((text,))?,
            }
        }
        PolicyValue::Text(text) | PolicyValue::Other(text) => PyString::new(py, text).into_any(),
        PolicyValue::List(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(python_value(py, item)?)?;
            }
            list.into_any()
        }
        PolicyValue::Map(entries) => {
            let dict = PyDict::new(py);
            for (key, value) in entries {
                dict.set_item(key.name(), python_value(py, value)?)?;
            }
            dict.into_any()
        }
    })
}

fn decimal_type(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    py.import("decimal")?.getattr("Decimal")
}

/// A Python object as the policy reader takes it. `depth` stops a container
/// that holds itself.
fn policy_value(value: &Bound<'_, PyAny>, depth: &Cell<usize>) -> PyResult<PolicyValue> {
    if value.is_none() {
        return Ok(PolicyValue::Null);
    }
    // `bool` is an `int`, and True is not a threshold.
    if let Ok(flag) = value.cast::<PyBool>() {
        return Ok(PolicyValue::Bool(flag.is_true()));
    }
    if let Ok(text) = value.cast::<PyString>() {
        return Ok(PolicyValue::Text(text.to_str()?.to_string()));
    }
    // Sequences of integers to Python, but no list of names to a caller.
    if value.is_instance_of::<PyBytes>() || value.is_instance_of::<PyByteArray>() {
        return Ok(PolicyValue::Other(shown(value)?));
    }
    if let Some(number) = policy_number(value)? {
        return Ok(PolicyValue::Number(number));
    }

    let is_mapping = value.cast::<PyMapping>().is_ok();
    if !is_mapping && value.cast::<PySequence>().is_err() {
        return Ok(PolicyValue::Other(shown(value)?));
    }
    if depth.get() >= MAX_DEPTH {
        return Err(PyValueError::new_err("the policy is nested too deeply"));
    }
    depth.set(depth.get() + 1);
    let converted = if is_mapping {
        let mut entries = Vec::new();
        for entry in value.call_method0("items")?.try_iter()? {
            let (key, value): (Bound<'_, PyAny>, Bound<'_, PyAny>) = entry?.extract()?;
            entries.push((policy_key(&key)?, policy_value(&value, depth)?));
        }
        PolicyValue::Map(entries)
    } else {
        let mut items = Vec::new();
        for item in value.try_iter()? {
            items.push(policy_value(&item?, depth)?);
        }
        PolicyValue::List(items)
    };
    depth.set(depth.get() - 1);
    Ok(converted)
}

/// A key keeps its `str()`: `Decimal("1.00")` names the column `1.00`.
fn policy_key(key: &Bound<'_, PyAny>) -> PyResult<PolicyKey> {
    if let Ok(text) = key.cast::<PyString>() {
        return Ok(PolicyKey::text(text.to_str()?.to_string()));
    }
    Ok(PolicyKey::other(
        key.str()?.to_str()?.to_string(),
        shown(key)?,
    ))
}

fn shown(value: &Bound<'_, PyAny>) -> PyResult<String> {
    Ok(value.repr()?.to_string_lossy().into_owned())
}

/// The number an object is, or `None` when it is none. Every real number
/// counts, numpy scalars, `Decimal` and `Fraction` included; only an `int`
/// counts as a whole number.
fn policy_number(value: &Bound<'_, PyAny>) -> PyResult<Option<PolicyNumber>> {
    let py = value.py();
    if value.is_instance_of::<PyInt>() {
        // `int()` drops what a subclass such as an enum prints.
        let digits: String = py.get_type::<PyInt>().call1((value,))?.str()?.extract()?;
        return Ok(PolicyNumber::integer(&digits));
    }
    if let Ok(float) = value.cast::<PyFloat>() {
        return Ok(Some(PolicyNumber::float(float.value())));
    }
    if value.is_instance(&decimal_type(py)?)? {
        let text: String = value.str()?.extract()?;
        // NaN and the infinities have no digits, and are no threshold.
        return Ok(Some(PolicyNumber::decimal(&text).unwrap_or_else(|| {
            PolicyNumber::converted(f64::NAN, false, text)
        })));
    }
    let rational = py.import("numbers")?.getattr("Rational")?;
    if value.is_instance(&rational)? {
        if value.getattr("denominator")?.eq(1)? {
            let digits: String = value.getattr("numerator")?.str()?.extract()?;
            let shown = shown(value)?;
            return Ok(PolicyNumber::decimal(&digits).map(|number| number.shown_as(shown)));
        }
        let Some(float) = as_float(value)? else {
            return Ok(Some(PolicyNumber::converted(
                f64::NAN,
                false,
                shown(value)?,
            )));
        };
        let fraction = py.import("fractions")?.getattr("Fraction")?;
        let exact = float.is_finite()
            && fraction
                .call1((PyFloat::new(py, float).repr()?,))?
                .eq(value)?;
        return Ok(Some(PolicyNumber::converted(float, exact, shown(value)?)));
    }
    if value.cast::<PyMapping>().is_ok() || value.cast::<PySequence>().is_ok() {
        return Ok(None);
    }
    // numpy's narrower floats and the like. They have no exact form to hold
    // the float against, so the float stands for them.
    match as_float(value)? {
        Some(float) => Ok(Some(PolicyNumber::converted(float, true, shown(value)?))),
        None => Ok(None),
    }
}

/// `float(value)`, or `None` when the object refuses or overflows one.
fn as_float(value: &Bound<'_, PyAny>) -> PyResult<Option<f64>> {
    let py = value.py();
    match py.get_type::<PyFloat>().call1((value,)) {
        Ok(float) => float.extract().map(Some),
        Err(error)
            if error.is_instance_of::<PyTypeError>(py)
                || error.is_instance_of::<PyValueError>(py)
                || error.is_instance_of::<pyo3::exceptions::PyOverflowError>(py) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
