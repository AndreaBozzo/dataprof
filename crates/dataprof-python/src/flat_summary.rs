//! Python bridge for the single Rust flat-summary decoder (#1246).
//!
//! Converts a Python `dict` into [`RawValue`], decodes it once through
//! [`FlatSummary::from_raw`], and hands Python the normalized accessor values,
//! comparison sides, and findings directly from the decoded struct.

use dataprof::QualityAnalysisStatus;
use dataprof_core::SlashDateOrder;
use dataprof_runtime::flat_summary::{
    FlatColumn, FlatColumnStats, FlatGroups, FlatQuality, FlatSummary, MAX_DEPTH, RawKey, RawValue,
};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString};

use crate::types::{
    analysis_settings_py, columns_without_value_checks_py, composite_keys_py, contributions_list,
    csv_metadata_py, findings_document, generator_py, metric_semantics_py, nested_records_py,
    recovery_events_py, score_bounds_py, semantic_hint_bindings_py, source_identity_py,
    timeliness_clock_dict,
};

/// A flat summary decoded once by `dataprof_runtime::flat_summary::FlatSummary`.
#[pyclass(name = "FlatSummary", frozen)]
pub struct PyFlatSummary {
    pub(crate) inner: FlatSummary,
}

#[pymethods]
impl PyFlatSummary {
    /// Decode a Python dict as a flat summary.
    #[staticmethod]
    fn from_dict(data: &Bound<'_, PyAny>) -> PyResult<Self> {
        let raw = py_to_raw(data, &mut Vec::new())?;
        let inner =
            FlatSummary::from_raw(&raw).map_err(|err| PyValueError::new_err(err.to_string()))?;
        Ok(Self { inner })
    }

    /// Return the normalized values mapping consumed by `_MappingAccessor`.
    fn to_accessor_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = &self.inner;
        let e = &s.execution;
        let dict = PyDict::new(py);

        // Execution fields sit at the top level of `_ReportView`'s mapping.
        dict.set_item("engine", e.engine.as_deref())?;
        dict.set_item(
            "recovery_events",
            e.recovery_events
                .as_deref()
                .map(|events| recovery_events_py(py, events))
                .transpose()?,
        )?;
        dict.set_item("rows_processed", e.rows_processed)?;
        dict.set_item("columns_detected", e.columns_detected)?;
        dict.set_item("scan_time_ms", e.scan_time_ms)?;
        dict.set_item("source_exhausted", e.source_exhausted)?;
        dict.set_item("truncation_reason", e.truncation_reason.as_deref())?;
        dict.set_item("bytes_consumed", e.bytes_consumed)?;
        dict.set_item("throughput_rows_sec", e.throughput_rows_sec)?;
        dict.set_item("memory_peak_mb", e.memory_peak_mb)?;
        dict.set_item("error_count", e.error_count)?;
        dict.set_item("ragged_row_count", e.ragged_row_count)?;
        dict.set_item("unterminated_quote", e.unterminated_quote)?;
        dict.set_item(
            "nested_records",
            e.nested_records
                .as_ref()
                .map(|nested| nested_records_py(py, nested))
                .transpose()?,
        )?;
        dict.set_item("sampling_applied", e.sampling_applied.unwrap_or(false))?;
        dict.set_item("sampling_applied_recorded", e.sampling_applied.is_some())?;
        dict.set_item("sampling_ratio", e.sampling_ratio)?;
        dict.set_item(
            "sampled_row_ranges",
            e.sampled_row_ranges
                .as_ref()
                .map(|ranges| ranges.iter().map(|r| r.to_vec()).collect::<Vec<_>>()),
        )?;

        // Flat summaries carry no canonical identity or file mtime.
        dict.set_item("id", py.None())?;
        dict.set_item("timestamp", py.None())?;
        dict.set_item("source", &s.source)?;
        dict.set_item("source_type", s.source_type.as_deref())?;
        dict.set_item(
            "source_format",
            s.source_format.as_ref().map(ToString::to_string),
        )?;
        dict.set_item("columns_declared", s.columns_declared)?;
        dict.set_item("modified_at", py.None())?;
        dict.set_item("schema_version", s.schema_version_or_zero())?;

        dict.set_item(
            "semantic_hint_bindings",
            semantic_hint_bindings_py(py, &s.semantic_hint_bindings)?,
        )?;
        dict.set_item(
            "metric_semantics",
            s.metric_semantics
                .as_ref()
                .map(|ms| metric_semantics_py(py, ms))
                .transpose()?,
        )?;
        dict.set_item(
            "struct_parent_null_columns",
            s.struct_parent_null_columns
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
        )?;
        dict.set_item(
            "analysis_settings",
            s.analysis_settings
                .as_ref()
                .map(|settings| analysis_settings_py(py, settings))
                .transpose()?,
        )?;
        dict.set_item(
            "composite_keys",
            s.composite_keys
                .as_deref()
                .map(|keys| composite_keys_py(py, keys))
                .transpose()?,
        )?;
        dict.set_item(
            "groups",
            s.groups
                .as_ref()
                .map(|groups| groups_to_py(py, groups))
                .transpose()?,
        )?;
        dict.set_item(
            "generator",
            s.generator
                .as_ref()
                .map(|g| generator_py(py, g))
                .transpose()?,
        )?;
        dict.set_item("row_fingerprint", s.row_fingerprint.as_deref())?;
        dict.set_item(
            "source_identity",
            s.source_identity
                .as_ref()
                .map(|id| source_identity_py(py, id))
                .transpose()?,
        )?;
        dict.set_item(
            "csv_metadata",
            s.csv_metadata
                .as_ref()
                .map(|meta| csv_metadata_py(py, meta))
                .transpose()?,
        )?;

        if let Some(q) = &s.quality {
            dict.set_item("quality", quality_to_py(py, q)?)?;
            dict.set_item("quality_score", q.overall_score)?;
            dict.set_item("quality_exact_dimensions", q.exact_dimensions.clone())?;
            dict.set_item("quality_sampled_dimensions", q.sampled_dimensions.clone())?;
            dict.set_item(
                "quality_diagnostic_sampled_dimensions",
                q.diagnostic_sampled_dimensions.clone(),
            )?;
            dict.set_item(
                "quality_score_bounds",
                q.score_bounds
                    .as_ref()
                    .map(|b| score_bounds_py(py, b))
                    .transpose()?,
            )?;
            dict.set_item(
                "quality_columns_without_value_checks",
                q.columns_without_value_checks
                    .as_deref()
                    .map(|cols| columns_without_value_checks_py(py, cols))
                    .transpose()?,
            )?;
        } else {
            dict.set_item("quality", py.None())?;
            dict.set_item("quality_score", py.None())?;
            dict.set_item("quality_exact_dimensions", py.None())?;
            dict.set_item("quality_sampled_dimensions", py.None())?;
            dict.set_item("quality_diagnostic_sampled_dimensions", py.None())?;
            dict.set_item("quality_score_bounds", py.None())?;
            dict.set_item("quality_columns_without_value_checks", py.None())?;
        }

        let (status_name, status_error) = match &s.quality_status {
            QualityAnalysisStatus::Computed => ("computed", None),
            QualityAnalysisStatus::NotRequested => ("not_requested", None),
            QualityAnalysisStatus::NoData => ("no_data", None),
            QualityAnalysisStatus::WithheldByProjection => ("withheld_by_projection", None),
            QualityAnalysisStatus::Failed { error } => ("failed", Some(error.as_str())),
            QualityAnalysisStatus::Unrecorded => ("unrecorded", None),
        };
        dict.set_item("quality_status", status_name)?;
        dict.set_item("quality_error", status_error)?;

        let columns = PyList::empty(py);
        for col in &s.columns {
            columns.append(column_to_py(py, col)?)?;
        }
        dict.set_item("column_profiles", columns)?;

        Ok(dict)
    }

    /// Evaluate the findings rules directly over the decoded flat summary.
    fn findings_json(
        &self,
        null_heavy_percentage: f64,
        mixed_types_percentage: f64,
    ) -> PyResult<String> {
        let policy = dataprof::FindingPolicy::new()
            .null_heavy_percentage(null_heavy_percentage)
            .mixed_types_percentage(mixed_types_percentage);
        let input = dataprof::FindingsInput::try_from(&self.inner)
            .map_err(|err| PyValueError::new_err(format!("findings(): {err}")))?;
        findings_document(policy.evaluate_input(&input))
    }
}

/// How an error names a Python value. The value may sit in an unknown field,
/// so one whose `repr()` fails is named by its type instead of raising.
fn py_repr(value: &Bound<'_, PyAny>) -> String {
    match value.repr() {
        Ok(repr) => repr.to_string_lossy().into_owned(),
        Err(_) => format!("<{}>", value.get_type()),
    }
}

/// `open` holds the containers being converted around `value`. One that holds
/// itself, or sits below [`MAX_DEPTH`], becomes a value no field accepts, so it
/// is refused where the decoder reads it and ignored in an unknown field.
fn py_to_raw(
    value: &Bound<'_, PyAny>,
    open: &mut Vec<*mut pyo3::ffi::PyObject>,
) -> PyResult<RawValue> {
    if value.is_none() {
        return Ok(RawValue::Null);
    }
    if let Ok(flag) = value.cast::<PyBool>() {
        return Ok(RawValue::Bool(flag.is_true()));
    }
    if value.is_instance_of::<PyInt>() {
        if let Ok(n) = value.extract::<i128>() {
            return Ok(RawValue::Int(n));
        }
        if let Ok(n) = value.extract::<u128>() {
            return Ok(RawValue::UInt(n));
        }
        // Python refuses to spell an integer past its digit limit.
        return Ok(match value.str() {
            Ok(digits) => RawValue::BigInt(digits.to_string_lossy().into_owned()),
            Err(_) => RawValue::Other(py_repr(value)),
        });
    }
    if let Ok(float) = value.cast::<PyFloat>() {
        return Ok(RawValue::Float(float.value()));
    }
    if let Ok(text) = value.cast::<PyString>() {
        // A lone surrogate, which JSON can spell, has no Rust string.
        return Ok(match text.to_str() {
            Ok(text) => RawValue::Str(text.to_string()),
            Err(_) => RawValue::Other(py_repr(value)),
        });
    }
    if let Ok(list) = value.cast::<PyList>() {
        if open.len() >= MAX_DEPTH {
            return Ok(RawValue::too_deep());
        }
        if open.contains(&value.as_ptr()) {
            return Ok(RawValue::Other(
                "<a container that holds itself>".to_string(),
            ));
        }
        open.push(value.as_ptr());
        let mut items = Vec::with_capacity(list.len());
        for item in list.iter() {
            items.push(py_to_raw(&item, open)?);
        }
        open.pop();
        return Ok(RawValue::Array(items));
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        if open.len() >= MAX_DEPTH {
            return Ok(RawValue::too_deep());
        }
        if open.contains(&value.as_ptr()) {
            return Ok(RawValue::Other(
                "<a container that holds itself>".to_string(),
            ));
        }
        open.push(value.as_ptr());
        let mut entries = Vec::with_capacity(dict.len());
        for (k, v) in dict.iter() {
            let text = k.cast::<PyString>().ok().and_then(|k| k.to_str().ok());
            let key = match text {
                Some(text) => RawKey::Text(text.to_string()),
                None => RawKey::Other(py_repr(&k)),
            };
            entries.push((key, py_to_raw(&v, open)?));
        }
        open.pop();
        return Ok(RawValue::Object(entries));
    }
    Ok(RawValue::Other(py_repr(value)))
}

fn groups_to_py<'py>(py: Python<'py>, groups: &FlatGroups) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    let slash_name = |order: SlashDateOrder| match order {
        SlashDateOrder::DayFirst => "day_first",
        SlashDateOrder::MonthFirst => "month_first",
        SlashDateOrder::AssumedDayFirst => "assumed_day_first",
        SlashDateOrder::Mixed => "mixed",
    };
    match groups {
        FlatGroups::Complete {
            columns,
            limit,
            items,
            slash_date_order,
        } => {
            dict.set_item("state", "complete")?;
            dict.set_item("columns", columns)?;
            dict.set_item("limit", *limit)?;
            let py_items = PyList::empty(py);
            for item in items {
                let item_dict = PyDict::new(py);
                item_dict.set_item("key", &item.key)?;
                item_dict.set_item("rows", item.rows)?;
                let cols = PyList::empty(py);
                for col in &item.column_profiles {
                    cols.append(column_to_py(py, col)?)?;
                }
                item_dict.set_item("column_profiles", cols)?;
                py_items.append(item_dict)?;
            }
            dict.set_item("items", py_items)?;
            if let Some(order) = slash_date_order {
                dict.set_item("slash_date_order", slash_name(*order))?;
            }
        }
        FlatGroups::Exceeded {
            columns,
            limit,
            slash_date_order,
        } => {
            dict.set_item("state", "exceeded")?;
            dict.set_item("columns", columns)?;
            dict.set_item("limit", *limit)?;
            if let Some(order) = slash_date_order {
                dict.set_item("slash_date_order", slash_name(*order))?;
            }
        }
        FlatGroups::Withheld {
            columns,
            limit,
            reason,
        } => {
            dict.set_item("state", "withheld")?;
            dict.set_item("columns", columns)?;
            dict.set_item("limit", *limit)?;
            dict.set_item("reason", reason)?;
        }
    }
    Ok(dict)
}

fn column_to_py<'py>(py: Python<'py>, col: &FlatColumn) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &col.name)?;
    dict.set_item("data_type", col.data_type.as_deref())?;
    dict.set_item("total_count", col.total_count)?;
    dict.set_item("null_count", col.null_count)?;
    dict.set_item("fingerprint", col.fingerprint.as_deref())?;
    dict.set_item("null_percentage", col.null_percentage)?;
    dict.set_item("unique_count", col.unique_count)?;
    dict.set_item(
        "unique_count_is_approximate",
        col.unique_count_is_approximate,
    )?;
    dict.set_item("uniqueness_ratio", col.uniqueness_ratio)?;
    dict.set_item("invalid_count", col.invalid_count)?;
    if let Some(h) = &col.type_homogeneity {
        let map = PyDict::new(py);
        // Sorted keys, matching the native extension and `_homogeneity_counts`.
        map.set_item("boolean", h.boolean)?;
        map.set_item("date", h.date)?;
        map.set_item("numeric", h.numeric)?;
        map.set_item("text", h.text)?;
        dict.set_item("type_homogeneity", map)?;
    } else {
        dict.set_item("type_homogeneity", py.None())?;
    }
    dict.set_item("locale_number_count", col.locale_number_count)?;
    dict.set_item("zero_padded_count", col.zero_padded_count)?;
    dict.set_item("dot_grouped_count", col.dot_grouped_count)?;
    dict.set_item("date_formats", &col.date_formats)?;
    dict.set_item("has_native_dates", col.has_native_dates)?;
    dict.set_item("numeric_date_count", col.numeric_date_count)?;
    dict.set_item(
        "numeric_date_form",
        col.numeric_date_form.map(|form| form.name()),
    )?;
    dict.set_item("pattern_values_checked", col.pattern_values_checked)?;
    if let Some(nt) = &col.native_type {
        let map = PyDict::new(py);
        map.set_item("system", &nt.system)?;
        map.set_item("name", &nt.name)?;
        dict.set_item("native_type", map)?;
    } else {
        dict.set_item("native_type", py.None())?;
    }
    if let Some(b) = col.value_bounds {
        dict.set_item("value_bounds", crate::types::value_bounds_py(py, b)?)?;
    }
    if let Some(vc) = &col.value_counts {
        dict.set_item("value_counts", crate::types::value_counts_py(py, vc)?)?;
    } else {
        dict.set_item("value_counts", py.None())?;
    }

    write_stats_to_py(py, &dict, col.stats.as_ref())?;

    if let Some(patterns) = &col.patterns {
        let list = PyList::empty(py);
        for p in patterns {
            let pd = PyDict::new(py);
            pd.set_item("name", &p.name)?;
            pd.set_item("regex", &p.regex)?;
            pd.set_item("match_count", p.match_count)?;
            pd.set_item("match_percentage", p.match_percentage)?;
            pd.set_item("category", &p.category)?;
            pd.set_item("confidence", p.confidence)?;
            list.append(pd)?;
        }
        dict.set_item("patterns", list)?;
    } else {
        dict.set_item("patterns", py.None())?;
    }

    Ok(dict)
}

fn write_stats_to_py<'py>(
    py: Python<'py>,
    dict: &Bound<'py, PyDict>,
    stats: Option<&FlatColumnStats>,
) -> PyResult<()> {
    let Some(s) = stats else {
        for key in [
            "min",
            "max",
            "mean",
            "std_dev",
            "variance",
            "median",
            "mode",
            "skewness",
            "kurtosis",
            "coefficient_of_variation",
            "quartiles",
            "is_approximate",
            "outlier_count",
            "exact",
            "min_length",
            "max_length",
            "avg_length",
            "true_count",
            "false_count",
            "true_ratio",
            "min_datetime",
            "max_datetime",
            "duration_days",
            "year_distribution",
            "month_distribution",
            "day_of_week_distribution",
            "hour_distribution",
            "slash_date_order",
            "largest_gap",
        ] {
            dict.set_item(key, py.None())?;
        }
        return Ok(());
    };

    dict.set_item("min", s.min)?;
    dict.set_item("max", s.max)?;
    dict.set_item("mean", s.mean)?;
    dict.set_item("std_dev", s.std_dev)?;
    dict.set_item("variance", s.variance)?;
    dict.set_item("median", s.median)?;
    dict.set_item("mode", s.mode)?;
    dict.set_item("skewness", s.skewness)?;
    dict.set_item("kurtosis", s.kurtosis)?;
    dict.set_item("coefficient_of_variation", s.coefficient_of_variation)?;
    if let Some(q) = &s.quartiles {
        let qd = PyDict::new(py);
        qd.set_item("q1", q.q1)?;
        qd.set_item("q2", q.q2)?;
        qd.set_item("q3", q.q3)?;
        if let Some(iqr) = q.iqr {
            qd.set_item("iqr", iqr)?;
        }
        dict.set_item("quartiles", qd)?;
    } else {
        dict.set_item("quartiles", py.None())?;
    }
    dict.set_item("is_approximate", s.is_approximate)?;
    dict.set_item("outlier_count", s.outlier_count)?;
    if let Some(exact) = &s.exact {
        let ed = PyDict::new(py);
        for (k, v) in exact {
            ed.set_item(k, v.as_deref())?;
        }
        dict.set_item("exact", ed)?;
    } else {
        dict.set_item("exact", py.None())?;
    }
    dict.set_item("min_length", s.min_length)?;
    dict.set_item("max_length", s.max_length)?;
    dict.set_item("avg_length", s.avg_length)?;
    dict.set_item("true_count", s.true_count)?;
    dict.set_item("false_count", s.false_count)?;
    dict.set_item("true_ratio", s.true_ratio)?;
    dict.set_item("min_datetime", s.min_datetime.as_deref())?;
    dict.set_item("max_datetime", s.max_datetime.as_deref())?;
    dict.set_item("duration_days", s.duration_days)?;
    if let Some(dist) = &s.year_distribution {
        let d = PyDict::new(py);
        for (k, v) in dist {
            d.set_item(k.to_string(), *v)?;
        }
        dict.set_item("year_distribution", d)?;
    } else {
        dict.set_item("year_distribution", py.None())?;
    }
    if let Some(dist) = &s.month_distribution {
        let d = PyDict::new(py);
        for (k, v) in dist {
            d.set_item(k.to_string(), *v)?;
        }
        dict.set_item("month_distribution", d)?;
    } else {
        dict.set_item("month_distribution", py.None())?;
    }
    if let Some(dist) = &s.day_of_week_distribution {
        let d = PyDict::new(py);
        for (k, v) in dist {
            d.set_item(k, *v)?;
        }
        dict.set_item("day_of_week_distribution", d)?;
    } else {
        dict.set_item("day_of_week_distribution", py.None())?;
    }
    if let Some(dist) = &s.hour_distribution {
        let d = PyDict::new(py);
        for (k, v) in dist {
            d.set_item(k.to_string(), *v)?;
        }
        dict.set_item("hour_distribution", d)?;
    } else {
        dict.set_item("hour_distribution", py.None())?;
    }
    dict.set_item(
        "slash_date_order",
        s.slash_date_order.map(|order| match order {
            SlashDateOrder::DayFirst => "day_first",
            SlashDateOrder::MonthFirst => "month_first",
            SlashDateOrder::AssumedDayFirst => "assumed_day_first",
            SlashDateOrder::Mixed => "mixed",
        }),
    )?;
    if let Some(gap) = &s.largest_gap {
        let gd = PyDict::new(py);
        gd.set_item("days", gap.days)?;
        gd.set_item("from", &gap.from)?;
        gd.set_item("to", &gap.to)?;
        dict.set_item("largest_gap", gd)?;
    } else {
        dict.set_item("largest_gap", py.None())?;
    }
    Ok(())
}

/// Drop from an exported metric block the fields the summary did not record.
fn keep_recorded(quality: &FlatQuality, block: &str, metrics: &Bound<'_, PyDict>) -> PyResult<()> {
    for key in metrics.keys() {
        if !quality.records(block, &key.extract::<String>()?) {
            metrics.del_item(key)?;
        }
    }
    Ok(())
}

fn quality_to_py<'py>(py: Python<'py>, q: &FlatQuality) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("overall_score", q.overall_score)?;
    dict.set_item("overall_quality_score", q.overall_score)?;
    dict.set_item("low_sample_warning", q.low_sample_warning)?;
    dict.set_item(
        "assessed_dimensions",
        q.assessed_dimensions
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
    )?;

    let scores = PyDict::new(py);
    for (dim, score) in &q.dimension_scores {
        scores.set_item(dim, *score)?;
    }
    dict.set_item("dimension_scores", scores)?;

    let weights = q.score_weights.unwrap_or_default();
    let weights_dict = PyDict::new(py);
    weights_dict.set_item("completeness", weights.completeness)?;
    weights_dict.set_item("consistency", weights.consistency)?;
    weights_dict.set_item("uniqueness", weights.uniqueness)?;
    weights_dict.set_item("accuracy", weights.accuracy)?;
    weights_dict.set_item("timeliness", weights.timeliness)?;
    weights_dict.set_item("validity", weights.validity)?;
    weights_dict.set_item("precision", weights.precision)?;
    dict.set_item("score_weights", weights_dict)?;
    dict.set_item("score_weights_recorded", q.score_weights.is_some())?;

    if let Some(c) = &q.completeness {
        let m = PyDict::new(py);
        m.set_item("missing_values_ratio", c.missing_values_ratio)?;
        m.set_item("complete_records_ratio", c.complete_records_ratio)?;
        m.set_item("null_columns", c.null_columns.as_slice())?;
        m.set_item("total_cells", c.total_cells)?;
        if let Some(contribs) = &c.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "completeness", &m)?;
        dict.set_item("completeness", m)?;
    } else {
        dict.set_item("completeness", py.None())?;
    }

    if let Some(c) = &q.consistency {
        let m = PyDict::new(py);
        m.set_item("data_type_consistency", c.data_type_consistency)?;
        m.set_item("format_violations", c.format_violations)?;
        m.set_item("encoding_issues", c.encoding_issues)?;
        m.set_item("values_checked", c.values_checked)?;
        if let Some(contribs) = &c.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "consistency", &m)?;
        dict.set_item("consistency", m)?;
    } else {
        dict.set_item("consistency", py.None())?;
    }

    if let Some(u) = &q.uniqueness {
        let m = PyDict::new(py);
        m.set_item("duplicate_rows", u.duplicate_rows)?;
        m.set_item("key_uniqueness", u.key_uniqueness)?;
        m.set_item("high_cardinality_warning", u.high_cardinality_warning)?;
        m.set_item("rows_checked", u.rows_checked)?;
        m.set_item("key_column", u.key_column.as_deref())?;
        if let Some(checked) = u.key_values_checked {
            m.set_item("key_values_checked", checked)?;
        }
        m.set_item("duplicate_rows_approximate", u.duplicate_rows_approximate)?;
        if let Some(limit) = u.duplicate_rows_exact_limit {
            m.set_item("duplicate_rows_exact_limit", limit)?;
        }
        if let Some(contribs) = &u.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "uniqueness", &m)?;
        dict.set_item("uniqueness", m)?;
    } else {
        dict.set_item("uniqueness", py.None())?;
    }

    if let Some(a) = &q.accuracy {
        let m = PyDict::new(py);
        m.set_item("outlier_ratio", a.outlier_ratio)?;
        if let Some(tested) = a.outlier_values_checked {
            m.set_item("outlier_values_checked", tested)?;
        }
        m.set_item("range_violations", a.range_violations)?;
        m.set_item("negative_values_in_positive", a.negative_values_in_positive)?;
        m.set_item("numeric_values_checked", a.numeric_values_checked)?;
        m.set_item("rule_values_checked", a.rule_values_checked)?;
        m.set_item("rule_violating_values", a.rule_violating_values)?;
        if let Some(contribs) = &a.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "accuracy", &m)?;
        dict.set_item("accuracy", m)?;
    } else {
        dict.set_item("accuracy", py.None())?;
    }

    if let Some(t) = &q.timeliness {
        let m = PyDict::new(py);
        m.set_item("future_dates_count", t.future_dates_count)?;
        if let Some(survives) = t.future_dates_survive_slash_order {
            m.set_item("future_dates_survive_slash_order", survives)?;
        }
        m.set_item("stale_data_ratio", t.stale_data_ratio)?;
        m.set_item("temporal_violations", t.temporal_violations)?;
        if let Some(survives) = t.temporal_violations_survive_slash_order {
            m.set_item("temporal_violations_survive_slash_order", survives)?;
        }
        m.set_item("invalid_date_values", t.invalid_date_values)?;
        m.set_item("date_values_checked", t.date_values_checked)?;
        m.set_item("temporal_pairs_checked", t.temporal_pairs_checked)?;
        if let Some(clock) = &t.clock {
            m.set_item("clock", timeliness_clock_dict(py, clock)?)?;
        }
        if let Some(contribs) = &t.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "timeliness", &m)?;
        dict.set_item("timeliness", m)?;
    } else {
        dict.set_item("timeliness", py.None())?;
    }

    if let Some(v) = &q.validity {
        let m = PyDict::new(py);
        m.set_item("valid_values_ratio", v.valid_values_ratio)?;
        m.set_item("invalid_values", v.invalid_values)?;
        m.set_item("values_checked", v.values_checked)?;
        if let Some(contribs) = &v.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "validity", &m)?;
        dict.set_item("validity", m)?;
    } else {
        dict.set_item("validity", py.None())?;
    }

    if let Some(p) = &q.precision {
        let m = PyDict::new(py);
        m.set_item("decimal_places_consistency", p.decimal_places_consistency)?;
        m.set_item(
            "inconsistent_precision_values",
            p.inconsistent_precision_values,
        )?;
        m.set_item("numeric_values_checked", p.numeric_values_checked)?;
        if let Some(contribs) = &p.contributions {
            m.set_item("contributions", contributions_list(py, contribs)?)?;
        }
        keep_recorded(q, "precision", &m)?;
        dict.set_item("precision", m)?;
    } else {
        dict.set_item("precision", py.None())?;
    }

    Ok(dict)
}
