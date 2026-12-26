use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyByteArray, PyBytes, PyInt, PyMapping, PySequence, PyString};

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use dataprof::{
    DEFAULT_VALUE_COUNTS_LIMIT, FileFormat, JsonErrorPolicy, Locale, MAX_GROUP_LIMIT,
    MAX_VALUE_COUNTS_LIMIT, MetricPack, Profiler, QualityDimension, StopCondition,
};

use super::null_values::PyNullValues;
use super::progress::py_callback_to_sink;
use super::stop_condition::PyStopCondition;

/// Python-friendly profiler configuration.
///
/// Maps Python kwargs to Rust `ProfilerConfig` fields with validation.
#[pyclass(name = "ProfilerConfig", from_py_object)]
#[derive(Clone, Default)]
pub struct PyProfilerConfig {
    null_values: Option<PyNullValues>,
    pub(crate) memory_limit_mb: Option<usize>,
    pub(crate) format_override: Option<FileFormat>,
    pub(crate) max_rows: Option<u64>,
    pub(crate) csv_delimiter: Option<u8>,
    pub(crate) csv_flexible: Option<bool>,
    pub(crate) csv_skip_lines: Option<u64>,
    pub(crate) csv_encoding: Option<dataprof::CsvEncoding>,
    pub(crate) json_error_policy: JsonErrorPolicy,
    pub(crate) stop_condition: Option<PyStopCondition>,
    pub(crate) on_progress: Option<Arc<Py<PyAny>>>,
    pub(crate) progress_interval_ms: Option<u64>,
    pub(crate) quality_dimensions: Option<Vec<QualityDimension>>,
    pub(crate) metric_packs: Option<Vec<MetricPack>>,
    pub(crate) columns: Option<Vec<String>>,
    pub(crate) locale: Option<Locale>,
    pub(crate) reference_date: Option<chrono::NaiveDate>,
    pub(crate) duplicate_rows_exact_limit: Option<usize>,
    pub(crate) threads: Option<usize>,
    pub(crate) unique_count_exact_limits: BTreeMap<String, usize>,
    pub(crate) optional_unique_count_exact_limits: BTreeMap<String, usize>,
    pub(crate) value_counts: BTreeMap<String, usize>,
    pub(crate) value_bounds: BTreeMap<String, dataprof::ValueBounds>,
    group_value_bounds: BTreeMap<String, dataprof::ValueBounds>,
    pub(crate) group_by: Option<String>,
    pub(crate) group_limit: Option<usize>,
    pub(crate) unique_keys: Vec<Vec<String>>,
    pub(crate) unique_keys_exact_limit: Option<usize>,
    pub(crate) unchanged_ignore_columns: Vec<String>,
    pub(crate) positive_columns: Vec<String>,
    pub(crate) identifier_columns: Vec<String>,
    pub(crate) temporal_columns: Vec<String>,
    pub(crate) temporal_pairs: Vec<(String, String)>,
    pub(crate) content_digest: Option<bool>,
}

/// An argument removed with the incremental engine. Any value given for it,
/// `None` included, is an error, so extraction accepts every object and only
/// records that one was passed.
#[derive(Clone, Copy)]
pub(crate) enum RemovedArg {
    Absent,
    Given,
}

impl<'a, 'py> FromPyObject<'a, 'py> for RemovedArg {
    type Error = std::convert::Infallible;

    fn extract(_obj: Borrowed<'a, 'py, PyAny>) -> Result<Self, Self::Error> {
        Ok(Self::Given)
    }
}

#[pymethods]
impl PyProfilerConfig {
    #[new]
    #[pyo3(signature = (
        engine = RemovedArg::Absent,
        chunk_size = RemovedArg::Absent,
        memory_limit_mb = None,
        format = None,
        max_rows = None,
        csv_delimiter = None,
        csv_flexible = None,
        jsonl_on_error = None,
        sampling = RemovedArg::Absent,
        stop_condition = None,
        on_progress = None,
        progress_interval_ms = None,
        quality_dimensions = None,
        metrics = None,
        locale = None,
        positive_columns = None,
        identifier_columns = None,
        temporal_columns = None,
        columns = None,
        temporal_pairs = None,
        reference_date = None,
        duplicate_rows_exact_limit = None,
        unique_count_exact_limits = None,
        value_counts = None,
        value_bounds = None,
        group_value_bounds = None,
        group_by = None,
        group_limit = None,
        unique_keys = None,
        unique_keys_exact_limit = None,
        unchanged_ignore_columns = None,
        content_digest = None,
        encoding = None,
        *,
        null_values = None,
        threads = None,
        csv_skip_lines = None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        engine: RemovedArg,
        chunk_size: RemovedArg,
        memory_limit_mb: Option<usize>,
        format: Option<&str>,
        max_rows: Option<u64>,
        csv_delimiter: Option<&str>,
        csv_flexible: Option<bool>,
        jsonl_on_error: Option<&str>,
        sampling: RemovedArg,
        stop_condition: Option<PyStopCondition>,
        on_progress: Option<Py<PyAny>>,
        progress_interval_ms: Option<u64>,
        quality_dimensions: Option<Vec<String>>,
        metrics: Option<Vec<String>>,
        locale: Option<String>,
        positive_columns: Option<Vec<String>>,
        identifier_columns: Option<Vec<String>>,
        temporal_columns: Option<Vec<String>>,
        columns: Option<Vec<String>>,
        temporal_pairs: Option<Vec<Vec<String>>>,
        reference_date: Option<&Bound<'_, PyAny>>,
        duplicate_rows_exact_limit: Option<usize>,
        unique_count_exact_limits: Option<BTreeMap<String, usize>>,
        value_counts: Option<&Bound<'_, PyAny>>,
        value_bounds: Option<&Bound<'_, pyo3::types::PyDict>>,
        group_value_bounds: Option<&Bound<'_, pyo3::types::PyDict>>,
        group_by: Option<String>,
        group_limit: Option<&Bound<'_, PyAny>>,
        unique_keys: Option<Vec<Vec<String>>>,
        unique_keys_exact_limit: Option<usize>,
        unchanged_ignore_columns: Option<Vec<String>>,
        content_digest: Option<bool>,
        encoding: Option<&str>,
        null_values: Option<&Bound<'_, PyAny>>,
        threads: Option<usize>,
        csv_skip_lines: Option<u64>,
    ) -> PyResult<Self> {
        for (name, value) in [
            ("engine", engine),
            ("chunk_size", chunk_size),
            ("sampling", sampling),
        ] {
            if matches!(value, RemovedArg::Given) {
                return Err(removed_option(name));
            }
        }
        if unique_keys_exact_limit == Some(0) {
            return Err(PyValueError::new_err(
                "unique_keys_exact_limit must be at least 1",
            ));
        }
        let unique_count_exact_limits = unique_count_exact_limits.unwrap_or_default();
        if let Some((name, _)) = unique_count_exact_limits
            .iter()
            .find(|(_, limit)| **limit == 0)
        {
            return Err(PyValueError::new_err(format!(
                "unique_count_exact_limits[{name:?}] must be at least 1"
            )));
        }
        let value_counts = match value_counts {
            Some(obj) => parse_value_counts(obj)?,
            None => BTreeMap::new(),
        };
        let group_limit = group_limit.map(parse_group_limit).transpose()?;
        let format_override = format.map(parse_format).transpose()?;
        let csv_encoding = encoding
            .map(str::parse)
            .transpose()
            .map_err(PyValueError::new_err)?;
        let json_error_policy = jsonl_on_error
            .map(parse_json_error_policy)
            .transpose()?
            .unwrap_or_default();
        let csv_delimiter = csv_delimiter
            .map(|d| {
                if d.len() != 1 {
                    return Err(PyValueError::new_err(
                        "csv_delimiter must be a single ASCII character",
                    ));
                }
                Ok(d.as_bytes()[0])
            })
            .transpose()?;

        if max_rows.is_some() && stop_condition.is_some() {
            return Err(PyValueError::new_err(
                "Cannot specify both max_rows and stop_condition. \
                 Use StopCondition.max_rows() within a composed stop_condition instead.",
            ));
        }

        if let Some(ref cb) = on_progress {
            Python::attach(|py| -> PyResult<()> {
                if !cb.bind(py).is_callable() {
                    return Err(pyo3::exceptions::PyTypeError::new_err(
                        "on_progress must be a callable (e.g., a function or lambda)",
                    ));
                }
                Ok(())
            })?;
        }

        // Parse quality_dimensions strings into QualityDimension enums
        let quality_dimensions = quality_dimensions
            .map(|dims| {
                dims.iter()
                    .map(|s| s.parse::<QualityDimension>().map_err(PyValueError::new_err))
                    .collect::<PyResult<Vec<_>>>()
            })
            .transpose()?;

        let reference_date = reference_date.map(parse_reference_date).transpose()?;

        // A limit of zero would estimate every count from the first row, which
        // no caller asking for an exact count means.
        if threads == Some(0) {
            return Err(PyValueError::new_err("threads must be at least 1"));
        }
        if duplicate_rows_exact_limit == Some(0) {
            return Err(PyValueError::new_err(
                "duplicate_rows_exact_limit must be at least 1 distinct row",
            ));
        }

        // Parse the locale tag here rather than storing it raw: an unrecognised
        // tag suppresses every locale-specific pattern, so accepting one would
        // return a plausible, emptier report with nothing saying why.
        let locale = Locale::parse_optional(locale.as_deref()).map_err(PyValueError::new_err)?;

        // Taken as sequences, so a pair read from JSON as a list works like a
        // tuple; anything but two names is refused rather than cut to fit.
        let temporal_pairs = temporal_pairs
            .unwrap_or_default()
            .into_iter()
            .map(|pair| match <[String; 2]>::try_from(pair) {
                Ok([start, end]) => Ok((start, end)),
                Err(pair) => Err(PyValueError::new_err(format!(
                    "temporal_pairs entries must be (start, end) column pairs, got {} name(s)",
                    pair.len()
                ))),
            })
            .collect::<PyResult<Vec<_>>>()?;

        // Parse metrics strings into MetricPack enums
        let metric_packs = metrics
            .map(|packs| {
                packs
                    .iter()
                    .map(|s| s.parse::<MetricPack>().map_err(PyValueError::new_err))
                    .collect::<PyResult<Vec<_>>>()
            })
            .transpose()?;

        Ok(Self {
            null_values: null_values.map(PyNullValues::parse).transpose()?,
            memory_limit_mb,
            format_override,
            max_rows,
            csv_delimiter,
            csv_flexible,
            csv_skip_lines,
            csv_encoding,
            json_error_policy,
            stop_condition,
            on_progress: on_progress.map(Arc::new),
            progress_interval_ms,
            quality_dimensions,
            metric_packs,
            columns,
            locale,
            reference_date,
            duplicate_rows_exact_limit,
            threads,
            unique_count_exact_limits,
            optional_unique_count_exact_limits: BTreeMap::new(),
            value_counts,
            value_bounds: value_bounds
                .map(parse_value_bounds)
                .transpose()?
                .unwrap_or_default(),
            group_value_bounds: group_value_bounds
                .map(parse_value_bounds)
                .transpose()?
                .unwrap_or_default(),
            group_by,
            group_limit,
            unique_keys: unique_keys.unwrap_or_default(),
            unique_keys_exact_limit,
            unchanged_ignore_columns: unchanged_ignore_columns.unwrap_or_default(),
            positive_columns: positive_columns.unwrap_or_default(),
            identifier_columns: identifier_columns.unwrap_or_default(),
            temporal_columns: temporal_columns.unwrap_or_default(),
            temporal_pairs,
            content_digest,
        })
    }

    #[getter]
    fn null_values(&self) -> Option<PyNullValues> {
        self.null_values.clone()
    }

    /// Memory limit in MB
    #[getter]
    fn memory_limit_mb(&self) -> Option<usize> {
        self.memory_limit_mb
    }

    /// Format override
    #[getter]
    fn format(&self) -> Option<String> {
        self.format_override.as_ref().map(|f| f.to_string())
    }

    /// Maximum rows to process
    #[getter]
    fn max_rows(&self) -> Option<u64> {
        self.max_rows
    }

    /// CSV delimiter as a one-character string
    #[getter]
    fn csv_delimiter(&self) -> Option<String> {
        self.csv_delimiter.map(|d| (d as char).to_string())
    }

    /// Whether CSV parsing is flexible on ragged rows
    #[getter]
    fn csv_flexible(&self) -> Option<bool> {
        self.csv_flexible
    }

    /// Lines skipped before the CSV header
    #[getter]
    fn csv_skip_lines(&self) -> Option<u64> {
        self.csv_skip_lines
    }

    /// How malformed JSON/JSONL records are handled ("skip" or "strict")
    #[getter]
    fn jsonl_on_error(&self) -> &str {
        match self.json_error_policy {
            JsonErrorPolicy::Skip => "skip",
            JsonErrorPolicy::Strict => "strict",
        }
    }

    /// Locale for pattern detection, normalised to ISO 3166-1 alpha-2
    #[getter]
    fn locale(&self) -> Option<&str> {
        self.locale.map(|locale| locale.as_str())
    }

    /// The date timeliness measures against, or `None` for today's UTC date.
    #[getter]
    fn reference_date<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.reference_date
            .map(|date| {
                py.import("datetime")?
                    .getattr("date")?
                    .call_method1("fromisoformat", (date.format("%Y-%m-%d").to_string(),))
            })
            .transpose()
    }

    /// Threads one scan may use, or `None` for the available processors up to
    /// eight.
    #[getter]
    fn threads(&self) -> Option<usize> {
        self.threads
    }

    /// Distinct rows counted exactly for duplicate rows, or `None` for the
    /// default of one million.
    #[getter]
    fn duplicate_rows_exact_limit(&self) -> Option<usize> {
        self.duplicate_rows_exact_limit
    }

    #[getter]
    fn unique_count_exact_limits(&self) -> BTreeMap<String, usize> {
        self.unique_count_exact_limits.clone()
    }

    /// Clone with best-effort exact distinct limits used by `python -m dataprof.check`.
    fn _with_optional_unique_count_exact_limits(
        &self,
        limits: BTreeMap<String, usize>,
    ) -> PyResult<Self> {
        if let Some((name, _)) = limits.iter().find(|(_, limit)| **limit == 0) {
            return Err(PyValueError::new_err(format!(
                "unique_count_exact_limits[{name:?}] must be at least 1"
            )));
        }
        let mut copy = self.clone();
        copy.optional_unique_count_exact_limits = limits;
        Ok(copy)
    }

    #[getter]
    fn value_bounds(&self) -> BTreeMap<String, dataprof::ValueBounds> {
        self.value_bounds.clone()
    }

    #[getter]
    fn value_counts(&self) -> BTreeMap<String, usize> {
        self.value_counts.clone()
    }

    #[getter]
    fn group_by(&self) -> Option<String> {
        self.group_by.clone()
    }

    #[getter]
    fn group_limit(&self) -> Option<usize> {
        self.group_limit
    }

    #[getter]
    fn unique_keys(&self) -> Vec<Vec<String>> {
        self.unique_keys.clone()
    }

    #[getter]
    fn unique_keys_exact_limit(&self) -> Option<usize> {
        self.unique_keys_exact_limit
    }

    /// Columns excluded from the whole-row fingerprint used by `max_unchanged_days`.
    #[getter]
    fn unchanged_ignore_columns(&self) -> Vec<String> {
        self.unchanged_ignore_columns.clone()
    }

    /// Columns selected for profiling, or `None` for every column.
    #[getter]
    fn columns(&self) -> Option<Vec<String>> {
        self.columns.clone()
    }

    /// Columns expected to contain non-negative numeric values
    #[getter]
    fn positive_columns(&self) -> Vec<String> {
        self.positive_columns.clone()
    }

    /// Columns that should be treated as semantic identifiers
    #[getter]
    fn identifier_columns(&self) -> Vec<String> {
        self.identifier_columns.clone()
    }

    /// Columns whose values should contribute to timeliness metrics
    #[getter]
    fn temporal_columns(&self) -> Vec<String> {
        self.temporal_columns.clone()
    }

    /// Start/end column pairs timeliness compares as given
    #[getter]
    fn temporal_pairs(&self) -> Vec<(String, String)> {
        self.temporal_pairs.clone()
    }

    /// Whether to compute SHA-256 content digests for files and buffers (`None` = format default)
    #[getter]
    fn content_digest(&self) -> Option<bool> {
        self.content_digest
    }

    fn __repr__(&self) -> String {
        format!(
            "ProfilerConfig(memory_limit_mb={}, format={}, max_rows={})",
            self.memory_limit_mb
                .map(|s| s.to_string())
                .unwrap_or("None".into()),
            self.format()
                .map(|s| format!("'{}'", s))
                .unwrap_or("None".into()),
            self.max_rows
                .map(|s| s.to_string())
                .unwrap_or("None".into()),
        )
    }
}

impl PyProfilerConfig {
    // Direct interop calls accept both a config and a keyword.
    // Preserve explicit [] so that it also participates in conflict checks.
    pub(crate) fn resolve(
        config: Option<Self>,
        null_values: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let mut config = config.unwrap_or_default();
        if let Some(value) = null_values {
            if config.null_values.is_some() {
                return Err(PyValueError::new_err(
                    "null_values cannot be set in both config and the keyword argument",
                ));
            }
            config.null_values = Some(PyNullValues::parse(value)?);
        }
        Ok(config)
    }

    /// Build a configured `Profiler` from this config.
    pub(crate) fn to_profiler(&self) -> Profiler {
        let mut profiler = Profiler::new();

        if let Some(values) = &self.null_values {
            profiler = profiler.null_values(values.inner.clone());
        }
        if let Some(mb) = self.memory_limit_mb {
            profiler = profiler.memory_limit_mb(mb);
        }
        if let Some(ref fmt) = self.format_override {
            profiler = profiler.format(fmt.clone());
        }
        if let Some(max) = self.max_rows {
            profiler = profiler.stop_when(StopCondition::MaxRows(max));
        }
        if let Some(ref sc) = self.stop_condition {
            profiler = profiler.stop_when(sc.clone().into_inner());
        }
        if let Some(d) = self.csv_delimiter {
            profiler = profiler.csv_delimiter(d);
        }
        if let Some(f) = self.csv_flexible {
            profiler = profiler.csv_flexible(f);
        }
        if let Some(lines) = self.csv_skip_lines {
            profiler = profiler.csv_skip_lines(lines);
        }
        if let Some(encoding) = self.csv_encoding {
            profiler = profiler.csv_encoding(encoding);
        }
        profiler = profiler.json_error_policy(self.json_error_policy);
        if let Some(ref cb) = self.on_progress {
            profiler = profiler.progress_sink(py_callback_to_sink(Arc::clone(cb)));
        }
        if let Some(ms) = self.progress_interval_ms {
            profiler = profiler.progress_interval(Duration::from_millis(ms));
        }
        if let Some(ref dims) = self.quality_dimensions {
            profiler = profiler.quality_dimensions(dims.clone());
        }
        if let Some(ref packs) = self.metric_packs {
            profiler = profiler.metric_packs(packs.clone());
        }
        if let Some(ref columns) = self.columns {
            profiler = profiler.columns(columns.clone());
        }
        if let Some(l) = self.locale {
            profiler = profiler.locale(l);
        }
        if let Some(date) = self.reference_date {
            profiler = profiler.reference_date(date);
        }
        if let Some(limit) = self.duplicate_rows_exact_limit {
            profiler = profiler.duplicate_rows_exact_limit(limit);
        }
        if let Some(threads) = self.threads {
            profiler = profiler.threads(threads);
        }
        if !self.positive_columns.is_empty() {
            profiler = profiler.positive_columns(self.positive_columns.clone());
        }
        if !self.identifier_columns.is_empty() {
            profiler = profiler.identifier_columns(self.identifier_columns.clone());
        }
        if !self.temporal_columns.is_empty() {
            profiler = profiler.temporal_columns(self.temporal_columns.clone());
        }
        if !self.temporal_pairs.is_empty() {
            profiler = profiler.temporal_pairs(self.temporal_pairs.clone());
        }

        if let Some(ref column) = self.group_by {
            profiler = profiler.group_by(column.clone());
        }
        if let Some(limit) = self.group_limit {
            profiler = profiler.group_limit(limit);
        }
        if let Some(limit) = self.unique_keys_exact_limit {
            profiler = profiler.unique_keys_exact_limit(limit);
        }
        if let Some(enabled) = self.content_digest {
            profiler = profiler.content_digest(enabled);
        }
        profiler
            .unique_count_exact_limits(self.unique_count_exact_limits.clone())
            .optional_unique_count_exact_limits(self.optional_unique_count_exact_limits.clone())
            .value_counts(self.value_counts.clone())
            .value_bounds(self.value_bounds.clone())
            .group_value_bounds(self.group_value_bounds.clone())
            .unique_keys(self.unique_keys.clone())
            .unchanged_ignore_columns(self.unchanged_ignore_columns.clone())
    }

    /// The profiler for rows already in memory or streamed as Arrow batches,
    /// where a `max_rows` argument wins over the config's own stop condition.
    pub(crate) fn batch_profiler(&self, max_rows: Option<usize>) -> Profiler {
        let profiler = self.to_profiler();
        match max_rows {
            Some(max) => profiler.stop_when(StopCondition::MaxRows(max as u64)),
            None => profiler,
        }
    }
}

// Validate the original Python numbers through the gate before conversion
// to f64. In particular, extracting an integer directly can lose a digit.
fn parse_value_bounds(
    bounds: &Bound<'_, pyo3::types::PyDict>,
) -> PyResult<BTreeMap<String, dataprof::ValueBounds>> {
    use pyo3::types::PyDict;
    let fields = PyDict::new(bounds.py());
    let mins = PyDict::new(bounds.py());
    let maxes = PyDict::new(bounds.py());
    for (key, pair) in bounds.iter() {
        let name: String = key.extract()?;
        let (min, max): (Bound<'_, PyAny>, Bound<'_, PyAny>) = pair.extract().map_err(|_| {
            PyTypeError::new_err("value_bounds needs a (minimum, maximum) pair per column")
        })?;
        if min.is_none() && max.is_none() {
            return Err(PyValueError::new_err(format!(
                "value_bounds[{name:?}] needs at least one bound"
            )));
        }
        if !min.is_none() {
            mins.set_item(&name, min)?;
        }
        if !max.is_none() {
            maxes.set_item(&name, max)?;
        }
    }
    if !mins.is_empty() {
        fields.set_item("min_value", mins)?;
    }
    if !maxes.is_empty() {
        fields.set_item("max_value", maxes)?;
    }
    Ok(crate::PyQualityPolicy::new(&fields)?
        .document
        .policy()
        .value_bounds_requirements())
}

/// Parse `value_counts=` as either a list/sequence of column names (default
/// cap 64) or a mapping from column names to caps in `1..=1024`.
fn parse_value_counts(value: &Bound<'_, PyAny>) -> PyResult<BTreeMap<String, usize>> {
    if value.is_instance_of::<PyString>()
        || value.is_instance_of::<PyBytes>()
        || value.is_instance_of::<PyByteArray>()
    {
        return Err(PyTypeError::new_err(
            "value_counts must be a list of column names or a dict mapping column names to limits",
        ));
    }
    if let Ok(mapping) = value.cast::<PyMapping>() {
        let mut limits = BTreeMap::new();
        for entry in mapping.items()?.try_iter()? {
            let (raw_key, raw_val): (Bound<'_, PyAny>, Bound<'_, PyAny>) = entry?.extract()?;
            let Ok(name) = raw_key.cast::<PyString>() else {
                return Err(PyTypeError::new_err(
                    "value_counts dict keys must be column name strings",
                ));
            };
            let name = name.to_str()?.to_owned();
            if raw_val.is_instance_of::<PyBool>() || !raw_val.is_instance_of::<PyInt>() {
                return Err(PyTypeError::new_err(format!(
                    "value_counts[{name:?}] must be an integer between 1 and {MAX_VALUE_COUNTS_LIMIT}"
                )));
            }
            let limit: i64 = raw_val.extract().map_err(|_| {
                PyValueError::new_err(format!(
                    "value_counts[{name:?}] must be between 1 and {MAX_VALUE_COUNTS_LIMIT}"
                ))
            })?;
            if !(1..=MAX_VALUE_COUNTS_LIMIT as i64).contains(&limit) {
                return Err(PyValueError::new_err(format!(
                    "value_counts[{name:?}] must be between 1 and {MAX_VALUE_COUNTS_LIMIT}, got {limit}"
                )));
            }
            limits.insert(name, limit as usize);
        }
        return Ok(limits);
    }
    if let Ok(seq) = value.cast::<PySequence>() {
        let mut limits = BTreeMap::new();
        for item in seq.try_iter()? {
            let item = item?;
            let Ok(name) = item.cast::<PyString>() else {
                return Err(PyTypeError::new_err(
                    "value_counts list items must be column name strings",
                ));
            };
            limits
                .entry(name.to_str()?.to_owned())
                .or_insert(DEFAULT_VALUE_COUNTS_LIMIT);
        }
        return Ok(limits);
    }
    Err(PyTypeError::new_err(
        "value_counts must be a list of column names or a dict mapping column names to limits",
    ))
}

/// Parse `group_limit=` as an integer (not a bool) in `1..=1024`.
fn parse_group_limit(value: &Bound<'_, PyAny>) -> PyResult<usize> {
    if value.is_instance_of::<PyBool>() || !value.is_instance_of::<PyInt>() {
        return Err(PyTypeError::new_err(format!(
            "group_limit must be an integer between 1 and {MAX_GROUP_LIMIT}"
        )));
    }
    let limit: i64 = value.extract().map_err(|_| {
        PyValueError::new_err(format!(
            "group_limit must be between 1 and {MAX_GROUP_LIMIT}"
        ))
    })?;
    if !(1..=MAX_GROUP_LIMIT as i64).contains(&limit) {
        return Err(PyValueError::new_err(format!(
            "group_limit must be between 1 and {MAX_GROUP_LIMIT}, got {limit}"
        )));
    }
    Ok(limit as usize)
}

/// Read `reference_date=` as a `datetime.date` or a `YYYY-MM-DD` string.
///
/// A `datetime` is refused rather than cut to its date: which date it names
/// depends on a time zone the value may not carry, and timeliness compares
/// calendar dates.
fn parse_reference_date(value: &Bound<'_, PyAny>) -> PyResult<chrono::NaiveDate> {
    let datetime = value.py().import("datetime")?;
    let text = if value.is_instance(&datetime.getattr("datetime")?)? {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "reference_date must be a date, not a datetime: pass value.date() in the \
             time zone the dates in the data are written in",
        ));
    } else if value.is_instance(&datetime.getattr("date")?)? {
        value.call_method0("isoformat")?.extract::<String>()?
    } else if let Ok(text) = value.extract::<String>() {
        text
    } else {
        return Err(pyo3::exceptions::PyTypeError::new_err(format!(
            "reference_date must be a datetime.date or a 'YYYY-MM-DD' string, got {}",
            value.get_type().name()?
        )));
    };
    // `%Y` alone would accept a sign, more digits or a one-digit month.
    let well_formed = text.len() == 10
        && text.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        });
    well_formed
        .then(|| chrono::NaiveDate::parse_from_str(&text, "%Y-%m-%d").ok())
        .flatten()
        .ok_or_else(|| {
            PyValueError::new_err(format!(
                "reference_date must be a calendar date written YYYY-MM-DD, got {text:?}"
            ))
        })
}

/// The error for an option removed with the incremental CSV engine, naming the
/// removal and what to use in its place.
pub(crate) fn removed_option(name: &str) -> PyErr {
    let detail = match name {
        "engine" => "the columnar engine reads every CSV file, so there is nothing to choose",
        "chunk_size" => {
            "it only sized the reads of the incremental engine, which is gone; \
             use max_rows to profile a prefix"
        }
        _ => {
            "every strategy read the whole file before sampling it; \
             use max_rows to profile a prefix"
        }
    };
    PyValueError::new_err(format!(
        "{name}= was removed in 0.16: {detail}. Drop the argument."
    ))
}

fn parse_format(s: &str) -> PyResult<FileFormat> {
    match s.to_lowercase().as_str() {
        "csv" => Ok(FileFormat::Csv),
        "json" => Ok(FileFormat::Json),
        "jsonl" | "ndjson" => Ok(FileFormat::Jsonl),
        "parquet" => Ok(FileFormat::Parquet),
        _ => Err(PyValueError::new_err(format!(
            "Unknown format '{}'. Valid: csv, json, jsonl, parquet",
            s
        ))),
    }
}

fn parse_json_error_policy(s: &str) -> PyResult<JsonErrorPolicy> {
    match s.to_lowercase().as_str() {
        "skip" => Ok(JsonErrorPolicy::Skip),
        "strict" => Ok(JsonErrorPolicy::Strict),
        _ => Err(PyValueError::new_err(format!(
            "Unknown jsonl_on_error '{}'. Valid: skip, strict",
            s
        ))),
    }
}
