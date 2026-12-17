use pyo3::exceptions::PyAttributeError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

use dataprof::{
    AccuracyComparison, AccuracyScoring, ColumnProfile, ColumnStats, CompletenessScoring,
    ContributionCoverage, ContributionRuleValue, DataSource, DateForms, DateGap, DateStatistics,
    DistinctRatioUnits, JsonNumberReading, KeyColumnSource, KeyUniquenessUnits, NullTokenSet,
    OutlierSpread, OutlierUnits, Pattern, PatternMatchCount, PrecisionScoring, ProfileReport,
    QualityAnalysisStatus, QualityAssessment, QualityContribution, QualityDimension,
    QualityMetrics, QualityPolicy, QualityScores, RangeRuleCount, SampledScoreEstimator,
    ScoreInterval, SemanticHintKind, ShapeMomentEstimator, SlashDateConsistency, SlashDateOrder,
    SourceIdentity, StatisticRounding, StructParentNulls, TemporalPairOrder, TextLengthUnit,
    TimelinessStaleness, TruncationReason, ValueFacts,
};

/// Python wrapper for Pattern metrics
#[pyclass(name = "Pattern", from_py_object)]
#[derive(Clone)]
pub struct PyPattern {
    #[pyo3(get)]
    pub name: String,
    #[pyo3(get)]
    pub regex: String,
    #[pyo3(get)]
    pub match_count: usize,
    #[pyo3(get)]
    pub match_percentage: f64,
    #[pyo3(get)]
    pub category: String,
    #[pyo3(get)]
    pub confidence: f64,
}

impl From<&Pattern> for PyPattern {
    fn from(p: &Pattern) -> Self {
        Self {
            name: p.name.clone(),
            regex: p.regex.clone(),
            match_count: p.match_count,
            match_percentage: p.match_percentage,
            category: p.category.to_string(),
            confidence: p.confidence,
        }
    }
}

/// Python wrapper for ColumnProfile — column-level statistics.
#[pyclass(name = "ColumnProfile", from_py_object)]
#[derive(Clone)]
pub struct PyColumnProfile {
    #[pyo3(get)]
    pub name: String,
    #[pyo3(get)]
    pub data_type: String,
    #[pyo3(get)]
    pub total_count: usize,
    #[pyo3(get)]
    pub null_count: usize,
    /// Canonical, order-independent fingerprint of the complete column.
    #[pyo3(get)]
    pub fingerprint: Option<String>,
    #[pyo3(get)]
    pub unique_count: Option<usize>,
    /// `None` when `unique_count` is `None`; `Some(False)` for an exact count;
    /// `Some(True)` when it is a HyperLogLog estimate (~1% relative error).
    #[pyo3(get)]
    pub unique_count_is_approximate: Option<bool>,
    /// Non-null values that did not parse as a finite number — parse failures
    /// and non-finite tokens like `inf`/`NaN` — or failed the strict raw date
    /// predicate. `None` = check did not run (another column type, or
    /// statistics skipped); `Some(0)` = every non-null value was valid.
    #[pyo3(get)]
    pub invalid_count: Option<usize>,
    /// Count of non-null values per lexical class — `numeric`, `date`,
    /// `boolean`, `text` — over the values the profiler retained.
    ///
    /// Answers what `data_type` cannot: whether a `string` column is ordinary
    /// text or a column that defeated type inference. All four keys are always
    /// present; every count zero means the column was classified and had
    /// nothing to classify (all-null, or zero rows). `None` = the
    /// classification did not run, never "one uniform class".
    ///
    /// Sum the counts and compare against `total_count - null_count` to tell a
    /// full-column count from one bounded by the engine's reservoir sample.
    #[pyo3(get)]
    pub type_homogeneity: Option<std::collections::BTreeMap<String, usize>>,
    /// Of the `text` values in `type_homogeneity`, how many are numbers
    /// written with a decimal comma or digit-group separators (`10,50`,
    /// `1.234,56`, `1,234.56`). They are in no numeric statistic. `None` =
    /// the count did not run (or the report predates it); `Some(0)` = none.
    #[pyo3(get)]
    pub locale_number_count: Option<usize>,
    /// Of the `numeric` values in `type_homogeneity`, how many keep a leading
    /// zero (`007`, `08001`). At least 1% of them types the column as digit
    /// codes, so text; fewer leave it numeric, read as the numbers they
    /// spell. `None` = the count did not run (or the report predates it);
    /// `Some(0)` = none.
    #[pyo3(get)]
    pub zero_padded_count: Option<usize>,
    /// How many non-null values `patterns` were detected over: every value
    /// read, on every route. Short of `total_count - null_count`, the
    /// patterns describe a sample. `None` = detection did not run (or the
    /// report predates the count).
    #[pyo3(get)]
    pub pattern_values_checked: Option<usize>,
    /// The type the source declared for the column, as `{"system": ...,
    /// "name": ...}`: `{"system": "arrow", "name": "decimal128(12, 2)"}`.
    /// Provenance, not a measurement. `None` = the source declares no type
    /// (CSV, JSON, JSONL, Python objects, SQLite), or the report predates it.
    #[pyo3(get)]
    pub native_type: Option<std::collections::BTreeMap<String, String>>,
    /// Percentage of null values, or `None` for a zero-row column where the
    /// ratio (`null_count / total_count`) is undefined — absent means "not
    /// measured", never "0% nulls".
    #[pyo3(get)]
    pub null_percentage: Option<f64>,
    /// Distinct-value ratio over non-null values (`unique_count / (total_count - null_count)`),
    /// or `None` when distinct values were not counted or the column has no non-null values.
    #[pyo3(get)]
    pub uniqueness_ratio: Option<f64>,
    // Numeric statistics (None for non-numeric columns)
    #[pyo3(get)]
    pub min: Option<f64>,
    #[pyo3(get)]
    pub max: Option<f64>,
    #[pyo3(get)]
    pub mean: Option<f64>,
    #[pyo3(get)]
    pub std_dev: Option<f64>,
    #[pyo3(get)]
    pub variance: Option<f64>,
    #[pyo3(get)]
    pub median: Option<f64>,
    #[pyo3(get)]
    pub mode: Option<f64>,
    #[pyo3(get)]
    pub skewness: Option<f64>,
    #[pyo3(get)]
    pub kurtosis: Option<f64>,
    #[pyo3(get)]
    pub coefficient_of_variation: Option<f64>,
    #[pyo3(get)]
    pub quartiles: Option<std::collections::BTreeMap<String, Option<f64>>>,
    #[pyo3(get)]
    pub is_approximate: Option<bool>,
    #[pyo3(get)]
    pub outlier_count: Option<usize>,
    /// The exact order statistics of an integer or decimal column as
    /// canonical decimal strings, keyed by name; `None` on a float column
    /// (#1038). `ColumnProfile.exact` converts them.
    #[pyo3(get)]
    pub exact: Option<std::collections::BTreeMap<String, String>>,
    // Text statistics (None for non-text columns)
    #[pyo3(get)]
    pub min_length: Option<usize>,
    #[pyo3(get)]
    pub max_length: Option<usize>,
    #[pyo3(get)]
    pub avg_length: Option<f64>,
    // Boolean statistics (None for non-boolean columns)
    #[pyo3(get)]
    pub true_count: Option<usize>,
    #[pyo3(get)]
    pub false_count: Option<usize>,
    #[pyo3(get)]
    pub true_ratio: Option<f64>,
    // Date/datetime statistics (None for non-date columns)
    #[pyo3(get)]
    pub min_datetime: Option<String>,
    #[pyo3(get)]
    pub max_datetime: Option<String>,
    #[pyo3(get)]
    pub duration_days: Option<f64>,
    #[pyo3(get)]
    pub year_distribution: Option<std::collections::BTreeMap<String, usize>>,
    #[pyo3(get)]
    pub month_distribution: Option<std::collections::BTreeMap<String, usize>>,
    #[pyo3(get)]
    pub day_of_week_distribution: Option<std::collections::BTreeMap<String, usize>>,
    #[pyo3(get)]
    pub hour_distribution: Option<std::collections::BTreeMap<String, usize>>,
    #[pyo3(get)]
    pub slash_date_order: Option<String>,
    largest_gap: Option<DateGap>,
    // Patterns. `None` = detection did not run; `Some([])` = ran, nothing matched.
    #[pyo3(get)]
    pub patterns: Option<Vec<PyPattern>>,
}

impl From<&ColumnProfile> for PyColumnProfile {
    fn from(profile: &ColumnProfile) -> Self {
        // Zero-row columns have no values to measure, so ratios/aggregates are
        // undefined and reported as absent (None) rather than a misleading 0.0.
        // Raw counts (total_count, null_count, unique_count) stay as-is: they
        // are genuinely "analyzed, found N", where N may be 0.
        let has_rows = profile.total_count > 0;

        let null_percentage = if has_rows {
            Some((profile.null_count as f64 / profile.total_count as f64) * 100.0)
        } else {
            None
        };

        let uniqueness_ratio = profile.uniqueness_ratio();

        let (
            min,
            max,
            mean,
            std_dev,
            variance,
            median,
            mode,
            skewness,
            kurtosis,
            coefficient_of_variation,
            quartiles,
            is_approximate,
        ) = match &profile.stats {
            ColumnStats::Numeric(n) => {
                let q_map = n.quartiles.as_ref().map(|q| {
                    let mut m = std::collections::BTreeMap::new();
                    m.insert("q1".to_string(), Some(q.q1));
                    m.insert("q2".to_string(), Some(q.q2));
                    m.insert("q3".to_string(), Some(q.q3));
                    m.insert("iqr".to_string(), q.iqr);
                    m
                });
                (
                    Some(n.min),
                    Some(n.max),
                    Some(n.mean),
                    n.std_dev,
                    n.variance,
                    n.median,
                    n.mode,
                    n.skewness,
                    n.kurtosis,
                    n.coefficient_of_variation,
                    q_map,
                    n.is_approximate,
                )
            }
            ColumnStats::Boolean(_) => (
                None, None, None, None, None, None, None, None, None, None, None, None,
            ),
            _ => (
                None, None, None, None, None, None, None, None, None, None, None, None,
            ),
        };

        let outlier_count = match &profile.stats {
            ColumnStats::Numeric(n) => n.outlier_count,
            _ => None,
        };
        let exact = match &profile.stats {
            ColumnStats::Numeric(n) => n.exact.as_ref().map(|exact| {
                [
                    ("min", Some(&exact.min)),
                    ("max", Some(&exact.max)),
                    ("median", exact.median.as_ref()),
                    ("q1", exact.q1.as_ref()),
                    ("q2", exact.q2.as_ref()),
                    ("q3", exact.q3.as_ref()),
                    ("mode", exact.mode.as_ref()),
                ]
                .into_iter()
                .filter_map(|(key, value)| Some((key.to_string(), value?.clone())))
                .collect()
            }),
            _ => None,
        };

        // Length statistics of a zero-row text column were computed over no
        // values, so they are absent rather than 0.
        let (min_length, max_length, avg_length) = match &profile.stats {
            ColumnStats::Text(t) if has_rows => {
                (Some(t.min_length), Some(t.max_length), Some(t.avg_length))
            }
            _ => (None, None, None),
        };

        let (true_count, false_count, true_ratio) = match &profile.stats {
            ColumnStats::Boolean(b) => {
                (Some(b.true_count), Some(b.false_count), Some(b.true_ratio))
            }
            _ => (None, None, None),
        };

        let (
            min_datetime,
            max_datetime,
            duration_days,
            year_distribution,
            month_distribution,
            day_of_week_distribution,
            hour_distribution,
            slash_date_order,
            largest_gap,
        ) = match &profile.stats {
            ColumnStats::DateTime(d) => (
                Some(d.min_datetime.clone()),
                Some(d.max_datetime.clone()),
                Some(d.duration_days),
                Some(
                    d.year_distribution
                        .iter()
                        .map(|(k, v)| (k.to_string(), *v))
                        .collect(),
                ),
                Some(
                    d.month_distribution
                        .iter()
                        .map(|(k, v)| (k.to_string(), *v))
                        .collect(),
                ),
                Some(
                    d.day_of_week_distribution
                        .iter()
                        .map(|(k, v)| (k.clone(), *v))
                        .collect(),
                ),
                d.hour_distribution
                    .as_ref()
                    .map(|h| h.iter().map(|(k, v)| (k.to_string(), *v)).collect()),
                d.slash_date_order.map(|order| {
                    match order {
                        SlashDateOrder::DayFirst => "day_first",
                        SlashDateOrder::MonthFirst => "month_first",
                        SlashDateOrder::AssumedDayFirst => "assumed_day_first",
                        SlashDateOrder::Mixed => "mixed",
                    }
                    .to_string()
                }),
                d.largest_gap.clone(),
            ),
            _ => (None, None, None, None, None, None, None, None, None),
        };

        // Preserve the None/Some([]) distinction: `None` means detection never
        // ran, so redaction gates downstream cannot infer the column is safe.
        let patterns = profile
            .patterns
            .as_ref()
            .map(|ps| ps.iter().map(PyPattern::from).collect());

        // A BTreeMap, not a HashMap: the Python dict keeps insertion order, so
        // an unordered map would hand the same profile a different key order
        // from run to run and make serialized reports differ for no reason.
        let type_homogeneity = profile.type_homogeneity.as_ref().map(|h| {
            std::collections::BTreeMap::from([
                ("numeric".to_string(), h.numeric),
                ("date".to_string(), h.date),
                ("boolean".to_string(), h.boolean),
                ("text".to_string(), h.text),
            ])
        });

        Self {
            name: profile.name.clone(),
            data_type: profile.data_type.name().to_string(),
            total_count: profile.total_count,
            null_count: profile.null_count,
            fingerprint: profile.fingerprint.clone(),
            unique_count: profile.unique_count,
            unique_count_is_approximate: profile.unique_count_is_approximate,
            invalid_count: profile.invalid_count,
            type_homogeneity,
            locale_number_count: profile.locale_number_count,
            zero_padded_count: profile.zero_padded_count,
            pattern_values_checked: profile.pattern_values_checked,
            native_type: profile.native_type.as_ref().map(|native_type| {
                std::collections::BTreeMap::from([
                    ("system".to_string(), native_type.system.clone()),
                    ("name".to_string(), native_type.name.clone()),
                ])
            }),
            null_percentage,
            uniqueness_ratio,
            min,
            max,
            mean,
            std_dev,
            variance,
            median,
            mode,
            skewness,
            kurtosis,
            coefficient_of_variation,
            quartiles,
            is_approximate,
            outlier_count,
            exact,
            min_length,
            max_length,
            avg_length,
            true_count,
            false_count,
            true_ratio,
            min_datetime,
            max_datetime,
            duration_days,
            year_distribution,
            month_distribution,
            day_of_week_distribution,
            hour_distribution,
            slash_date_order,
            largest_gap,
            patterns,
        }
    }
}

#[pymethods]
impl PyColumnProfile {
    #[getter]
    fn largest_gap<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(gap) = &self.largest_gap else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        dict.set_item("days", gap.days)?;
        dict.set_item("from", &gap.from)?;
        dict.set_item("to", &gap.to)?;
        Ok(Some(dict))
    }

    fn __repr__(&self) -> String {
        let nulls = match self.null_percentage {
            Some(p) => format!("nulls={:.1}%", p),
            None => "nulls=n/a".to_string(),
        };
        let mut parts = vec![
            format!("name='{}'", self.name),
            format!("type='{}'", self.data_type),
            nulls,
        ];

        if let Some(unique) = self.unique_count {
            parts.push(format!("unique={}", unique));
        }
        if let Some(mean) = self.mean {
            parts.push(format!("mean={:.4}", mean));
        } else if let Some(avg_length) = self.avg_length {
            parts.push(format!("avg_len={:.4}", avg_length));
        } else if let Some(true_count) = self.true_count {
            let true_pct = self.true_ratio.unwrap_or(0.0) * 100.0;
            parts.push(format!("true={}({:.0}%)", true_count, true_pct));
        }

        format!("ColumnProfile({})", parts.join(", "))
    }
}

/// Python wrapper for one checked quality contribution.
#[pyclass(name = "QualityContribution", from_py_object)]
#[derive(Clone)]
pub struct PyQualityContribution {
    inner: QualityContribution,
}

impl From<QualityContribution> for PyQualityContribution {
    fn from(inner: QualityContribution) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyQualityContribution {
    #[getter]
    fn column(&self) -> Option<&str> {
        self.inner.column.as_deref()
    }

    #[getter]
    fn component(&self) -> &str {
        &self.inner.component
    }

    #[getter]
    fn checked(&self) -> usize {
        self.inner.checked
    }

    #[getter]
    fn failing(&self) -> usize {
        self.inner.failing
    }

    #[getter]
    fn scored(&self) -> bool {
        self.inner.scored
    }

    #[getter]
    fn rule(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        contribution_rule_dict(py, &self.inner.rule)
    }

    #[getter]
    fn coverage(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        contribution_coverage_py(py, self.inner.coverage)
    }

    fn __repr__(&self) -> String {
        format!(
            "QualityContribution(column={:?}, component={:?}, failing={}, checked={}, scored={})",
            self.inner.column,
            self.inner.component,
            self.inner.failing,
            self.inner.checked,
            self.inner.scored
        )
    }
}

/// Python wrapper for quality dimensions informed by ISO 8000/25012 concepts.
///
/// Exposes nested dimension accessors
/// (completeness, consistency, uniqueness, accuracy, timeliness,
/// validity, precision).
/// Un-computed dimensions are `None` at the Python level.
#[pyclass(name = "DataQualityMetrics", from_py_object)]
#[derive(Clone)]
pub struct PyDataQualityMetrics {
    inner: QualityMetrics,
    scores: Option<QualityScores>,
}

impl From<&QualityMetrics> for PyDataQualityMetrics {
    fn from(m: &QualityMetrics) -> Self {
        Self {
            inner: m.clone(),
            scores: None,
        }
    }
}

#[pymethods]
impl PyDataQualityMetrics {
    // Shared with the restored-report adapter so removed names and migration
    // hints have a single definition. This private helper always raises.
    #[staticmethod]
    fn _attribute_error(name: &str) -> PyResult<()> {
        let dimension = match name {
            "missing_values_ratio" | "complete_records_ratio" | "null_columns" => "completeness",
            "data_type_consistency" | "format_violations" | "encoding_issues" => "consistency",
            "duplicate_rows" | "key_uniqueness" | "high_cardinality_warning" => "uniqueness",
            "outlier_ratio" | "range_violations" | "negative_values_in_positive" => "accuracy",
            "future_dates_count"
            | "stale_data_ratio"
            | "temporal_violations"
            | "invalid_date_values" => "timeliness",
            _ => {
                return Err(PyAttributeError::new_err(format!(
                    "'DataQualityMetrics' object has no attribute {name:?}"
                )));
            }
        };
        Err(PyAttributeError::new_err(format!(
            "DataQualityMetrics.{name} was removed in 0.12; use quality.{dimension}[\"{name}\"] \
             instead (check quality.{dimension} is not None)."
        )))
    }

    fn __getattr__(&self, name: &str) -> PyResult<()> {
        Self::_attribute_error(name)
    }

    /// True when the underlying sample was below the recommended minimum
    /// (10 rows). Treat quality scores as directional rather than reliable
    /// when this is set.
    #[getter]
    fn low_sample_warning(&self) -> bool {
        self.inner.low_sample_warning
    }

    /// Relative weights used by the aggregate quality score.
    #[getter]
    fn score_weights(&self) -> std::collections::BTreeMap<String, f64> {
        let weights = self.inner.score_weights;
        std::collections::BTreeMap::from([
            ("completeness".to_string(), weights.completeness),
            ("consistency".to_string(), weights.consistency),
            ("uniqueness".to_string(), weights.uniqueness),
            ("accuracy".to_string(), weights.accuracy),
            ("timeliness".to_string(), weights.timeliness),
            ("validity".to_string(), weights.validity),
            ("precision".to_string(), weights.precision),
        ])
    }

    // -- Nested dimension accessors (composable API) --

    /// Completeness evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn completeness(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .completeness
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|c| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "missing_values_ratio".into(),
                    c.missing_values_ratio
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "complete_records_ratio".into(),
                    c.complete_records_ratio
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "null_columns".into(),
                    c.null_columns
                        .as_slice()
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "total_cells".into(),
                    c.total_cells.into_pyobject(py)?.unbind().into_any(),
                );
                if let Some(contributions) = &c.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Consistency evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn consistency(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .consistency
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|c| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "data_type_consistency".into(),
                    c.data_type_consistency
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "format_violations".into(),
                    c.format_violations.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "encoding_issues".into(),
                    c.encoding_issues.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "values_checked".into(),
                    c.values_checked.into_pyobject(py)?.unbind().into_any(),
                );
                if let Some(contributions) = &c.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Uniqueness evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn uniqueness(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .uniqueness
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|u| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "duplicate_rows".into(),
                    u.duplicate_rows.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "key_uniqueness".into(),
                    u.key_uniqueness.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "high_cardinality_warning".into(),
                    u.high_cardinality_warning
                        .into_pyobject(py)?
                        .to_owned()
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "rows_checked".into(),
                    u.rows_checked.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "key_column".into(),
                    u.key_column
                        .as_deref()
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                if let Some(values) = u.key_values_checked {
                    m.insert(
                        "key_values_checked".into(),
                        values.into_pyobject(py)?.unbind().into_any(),
                    );
                }
                m.insert(
                    "duplicate_rows_approximate".into(),
                    u.duplicate_rows_approximate
                        .into_pyobject(py)?
                        .to_owned()
                        .unbind()
                        .into_any(),
                );
                if let Some(limit) = u.duplicate_rows_exact_limit {
                    m.insert(
                        "duplicate_rows_exact_limit".into(),
                        limit.into_pyobject(py)?.unbind().into_any(),
                    );
                }
                if let Some(contributions) = &u.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Accuracy evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn accuracy(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .accuracy
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|a| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "outlier_ratio".into(),
                    a.outlier_ratio.into_pyobject(py)?.unbind().into_any(),
                );
                if let Some(tested) = a.outlier_values_checked {
                    m.insert(
                        "outlier_values_checked".into(),
                        tested.into_pyobject(py)?.unbind().into_any(),
                    );
                }
                m.insert(
                    "range_violations".into(),
                    a.range_violations.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "negative_values_in_positive".into(),
                    a.negative_values_in_positive
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "numeric_values_checked".into(),
                    a.numeric_values_checked
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "rule_values_checked".into(),
                    a.rule_values_checked.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "rule_violating_values".into(),
                    a.rule_violating_values
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                if let Some(contributions) = &a.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Timeliness evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn timeliness(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .timeliness
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|t| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "future_dates_count".into(),
                    t.future_dates_count.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "stale_data_ratio".into(),
                    t.stale_data_ratio.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "temporal_violations".into(),
                    t.temporal_violations.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "invalid_date_values".into(),
                    t.invalid_date_values.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "date_values_checked".into(),
                    t.date_values_checked.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "temporal_pairs_checked".into(),
                    t.temporal_pairs_checked
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                if let Some(clock) = &t.clock {
                    m.insert("clock".into(), timeliness_clock_dict(py, clock)?);
                }
                for (field, survives) in [
                    (
                        "future_dates_survive_slash_order",
                        t.future_dates_survive_slash_order,
                    ),
                    (
                        "temporal_violations_survive_slash_order",
                        t.temporal_violations_survive_slash_order,
                    ),
                ] {
                    if let Some(survives) = survives {
                        m.insert(
                            field.into(),
                            survives.into_pyobject(py)?.to_owned().unbind().into_any(),
                        );
                    }
                }
                if let Some(contributions) = &t.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Validity evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn validity(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .validity
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|v| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "valid_values_ratio".into(),
                    v.valid_values_ratio.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "invalid_values".into(),
                    v.invalid_values.into_pyobject(py)?.unbind().into_any(),
                );
                m.insert(
                    "values_checked".into(),
                    v.values_checked.into_pyobject(py)?.unbind().into_any(),
                );
                if let Some(contributions) = &v.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Precision evidence, or None when the dimension assessed nothing.
    ///
    /// Present exactly when the dimension had a denominator to divide by,
    /// which is exactly when its `dimension_scores()` entry is a number.
    /// Otherwise its ratios would be defaults rather than measurements, and
    /// a 100.0 out of zero checks reads as a clean bill of health for
    /// something nobody looked at (#622).
    ///
    /// `assessed_dimensions()` is that set narrowed to the dimensions
    /// carrying weight in the overall score, so the two coincide under the
    /// default weights but not under a custom zero weight.
    #[getter]
    fn precision(
        &self,
        py: Python<'_>,
    ) -> PyResult<Option<std::collections::BTreeMap<String, Py<PyAny>>>> {
        self.inner
            .precision
            .as_ref()
            .filter(|metrics| metrics.is_assessed())
            .map(|p| -> PyResult<_> {
                let mut m = std::collections::BTreeMap::new();
                m.insert(
                    "decimal_places_consistency".into(),
                    p.decimal_places_consistency
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "inconsistent_precision_values".into(),
                    p.inconsistent_precision_values
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                m.insert(
                    "numeric_values_checked".into(),
                    p.numeric_values_checked
                        .into_pyobject(py)?
                        .unbind()
                        .into_any(),
                );
                if let Some(contributions) = &p.contributions {
                    m.insert(
                        "contributions".into(),
                        contributions_list(py, contributions)?,
                    );
                }
                Ok(m)
            })
            .transpose()
    }

    /// Overall quality score (0-100): weighted average of the assessed
    /// dimension scores, renormalized over the assessed dimensions.
    /// Returns None when no dimension was assessable — nothing was analyzed,
    /// which is not the same as scoring zero. `assessed_dimensions()` is
    /// empty for exactly those reports.
    fn overall_quality_score(&self) -> Option<f64> {
        self.scores
            .as_ref()
            .map_or_else(|| self.inner.overall_score(), |scores| scores.overall_score)
    }

    /// Names of the dimensions that had data to assess and contribute to
    /// the overall score.
    fn assessed_dimensions(&self) -> Vec<String> {
        self.inner
            .assessed_dimensions()
            .iter()
            .map(|d| d.to_string())
            .collect()
    }

    /// Per-component contributions for one dimension, or a dict of all seven
    /// dimensions when `dimension` is omitted.
    #[pyo3(signature = (dimension=None))]
    fn contributions(&self, py: Python<'_>, dimension: Option<&str>) -> PyResult<Py<PyAny>> {
        let for_dim = |dim: QualityDimension| -> Option<Vec<PyQualityContribution>> {
            self.inner.dimension_contributions(dim).map(|entries| {
                entries
                    .iter()
                    .cloned()
                    .map(PyQualityContribution::from)
                    .collect()
            })
        };
        if let Some(name) = dimension {
            let dim = QualityDimension::all()
                .iter()
                .copied()
                .find(|d| d.to_string() == name)
                .ok_or_else(|| {
                    pyo3::exceptions::PyValueError::new_err(format!(
                        "Unknown quality dimension {name:?}; expected one of: \
                         completeness, consistency, uniqueness, accuracy, timeliness, validity, precision"
                    ))
                })?;
            return Ok(for_dim(dim).into_pyobject(py)?.unbind().into_any());
        }
        let dict = PyDict::new(py);
        for dim in QualityDimension::all() {
            dict.set_item(dim.to_string(), for_dim(dim))?;
        }
        Ok(dict.unbind().into_any())
    }

    /// Per-dimension scores (0-100). A dimension maps to None when it was
    /// not computed or had nothing to assess.
    fn dimension_scores(&self) -> std::collections::BTreeMap<String, Option<f64>> {
        if let Some(scores) = &self.scores {
            return scores.dimension_scores.clone();
        }
        std::collections::BTreeMap::from([
            ("completeness".to_string(), self.inner.completeness_score()),
            ("consistency".to_string(), self.inner.consistency_score()),
            ("uniqueness".to_string(), self.inner.uniqueness_score()),
            ("accuracy".to_string(), self.inner.accuracy_score()),
            ("timeliness".to_string(), self.inner.timeliness_score()),
            ("validity".to_string(), self.inner.validity_score()),
            ("precision".to_string(), self.inner.precision_score()),
        ])
    }

    fn __str__(&self) -> String {
        // Render only what was assessed: a skipped dimension must never print
        // "consistency=100.0%", a reassuring number with nothing behind it.
        // No overall score means no dimension was assessed, so there is
        // nothing below to render either.
        // Read through the accessors so a restored report prints the scores
        // it returns, not ones recomputed from rounded metrics.
        let Some(score) = self.overall_quality_score() else {
            return "DataQualityMetrics(not assessed)".to_string();
        };
        let dimension_scores = self.dimension_scores();
        let mut parts = vec![format!("score={score:.1}%")];
        for label in ["completeness", "consistency", "uniqueness"] {
            if let Some(v) = dimension_scores.get(label).copied().flatten() {
                parts.push(format!("{label}={v:.1}%"));
            }
        }
        format!("DataQualityMetrics({})", parts.join(", "))
    }

    fn __repr__(&self) -> String {
        // Name the dimensions the score is made of, not the metric structs
        // that happen to exist. A struct is present whenever its dimension was
        // requested, denominators or not, so listing those put seven names
        // next to a score built from four -- and next to `score=n/a`, seven
        // names beside no score at all.
        let assessed = self
            .inner
            .assessed_dimensions()
            .iter()
            .map(|dimension| dimension.to_string())
            .collect::<Vec<_>>();
        let score = match self.overall_quality_score() {
            Some(score) => format!("{score:.1}%"),
            None => "n/a".to_string(),
        };
        format!(
            "DataQualityMetrics(score={}, assessed=[{}], low_sample_warning={})",
            score,
            assessed.join(", "),
            self.inner.low_sample_warning,
        )
    }
}

/// Python wrapper for the full ProfileReport.
///
/// Wraps the Rust `ProfileReport` directly, exposing all `ExecutionMetadata`
/// fields and lazy-converting column profiles on access.
#[pyclass(name = "ProfileReport")]
pub struct PyProfileReport {
    pub(crate) inner: ProfileReport,
}

impl PyProfileReport {
    pub fn new(report: ProfileReport) -> Self {
        Self { inner: report }
    }
}

#[pymethods]
impl PyProfileReport {
    /// Stable identity stored in the canonical report document.
    #[getter]
    fn id(&self) -> &str {
        &self.inner.id
    }

    /// Creation time stored in the canonical report document.
    #[getter]
    fn timestamp(&self) -> &str {
        &self.inner.timestamp
    }

    /// Data source identifier (file path, dataframe name, etc.)
    #[getter]
    fn source(&self) -> String {
        self.inner.data_source.identifier()
    }

    /// Source type: "file", "dataframe", "stream", "query", "bytes"
    #[getter]
    fn source_type(&self) -> &str {
        match &self.inner.data_source {
            DataSource::File { .. } => "file",
            DataSource::DataFrame { .. } => "dataframe",
            DataSource::Stream { .. } => "stream",
            DataSource::Query { .. } => "query",
            DataSource::Bytes { .. } => "bytes",
        }
    }

    /// The format a file, bytes or stream source was parsed as, such as
    /// "csv", "jsonl", "parquet" or "arrow". None for a query or dataframe
    /// source, and for a stream that recorded none.
    #[getter]
    fn source_format(&self) -> Option<String> {
        self.inner.data_source.format().map(ToString::to_string)
    }

    /// Last modification timestamp of a file source (RFC 3339 UTC, second
    /// precision), or None for non-file sources and reports that did not
    /// record it.
    #[getter]
    fn modified_at(&self) -> Option<&str> {
        self.inner.data_source.modified_at()
    }

    /// Source library for DataFrame sources (e.g. "pandas", "polars")
    #[getter]
    fn source_library(&self) -> Option<String> {
        match &self.inner.data_source {
            DataSource::DataFrame { source_library, .. } => Some(source_library.to_string()),
            _ => None,
        }
    }

    /// Whether a dataframe source listed its columns before its rows. None for
    /// another kind of source, and for a report that did not record it.
    #[getter]
    fn columns_declared(&self) -> Option<bool> {
        self.inner.data_source.columns_declared()
    }

    /// Memory usage in bytes for DataFrame sources
    #[getter]
    fn memory_bytes(&self) -> Option<u64> {
        match &self.inner.data_source {
            DataSource::DataFrame { memory_bytes, .. } => *memory_bytes,
            _ => None,
        }
    }

    // -- ExecutionMetadata fields --

    /// Engine or parser that actually produced the report
    #[getter]
    fn engine(&self) -> Option<&str> {
        self.inner.execution.engine.as_deref()
    }

    /// Failed attempts and retries, or None if history was not recorded.
    #[getter]
    fn recovery_events<'py>(&self, py: Python<'py>) -> PyResult<Option<Vec<Bound<'py, PyDict>>>> {
        self.inner
            .execution
            .recovery_events
            .as_ref()
            .map(|events| {
                events
                    .iter()
                    .map(|event| {
                        let dict = PyDict::new(py);
                        dict.set_item("kind", event.kind.as_str())?;
                        dict.set_item("attempted", &event.attempted)?;
                        dict.set_item("retry", &event.retry)?;
                        dict.set_item("error", &event.error)?;
                        Ok(dict)
                    })
                    .collect()
            })
            .transpose()
    }

    /// Number of rows processed
    #[getter]
    fn rows_processed(&self) -> usize {
        self.inner.execution.rows_processed
    }

    /// Number of columns detected
    #[getter]
    fn columns_detected(&self) -> usize {
        self.inner.execution.columns_detected
    }

    /// Execution time in milliseconds
    #[getter]
    fn scan_time_ms(&self) -> u128 {
        self.inner.execution.scan_time_ms
    }

    /// Whether the entire source was consumed
    #[getter]
    fn source_exhausted(&self) -> bool {
        self.inner.execution.source_exhausted
    }

    /// Why processing stopped early (None if source was fully consumed)
    #[getter]
    fn truncation_reason(&self) -> Option<String> {
        self.inner
            .execution
            .truncation_reason
            .as_ref()
            .map(|r| match r {
                TruncationReason::MaxRows(n) => format!("max_rows({})", n),
                TruncationReason::MaxBytes(n) => format!("max_bytes({})", n),
                TruncationReason::MemoryPressure => "memory_pressure".to_string(),
                TruncationReason::StopCondition(s) => format!("stop_condition({})", s),
                TruncationReason::StreamClosed => "stream_closed".to_string(),
                TruncationReason::Timeout => "timeout".to_string(),
            })
    }

    /// Bytes consumed from source (if known)
    #[getter]
    fn bytes_consumed(&self) -> Option<u64> {
        self.inner.execution.bytes_consumed
    }

    /// Throughput in rows per second
    #[getter]
    fn throughput_rows_sec(&self) -> Option<f64> {
        self.inner.execution.throughput_rows_sec
    }

    /// Peak memory usage in MB
    #[getter]
    fn memory_peak_mb(&self) -> Option<f64> {
        self.inner.execution.memory_peak_mb
    }

    /// Number of errors encountered during profiling
    #[getter]
    fn error_count(&self) -> usize {
        self.inner.execution.error_count
    }

    /// Number of data rows whose field count differed from the header, or
    /// `None` when a loaded document omitted the count.
    ///
    /// Fresh reports always record an integer (`0` when no row was ragged).
    /// Nonzero means the source did not parse cleanly: extra fields were
    /// dropped or missing trailing fields padded to null. The rows are still
    /// profiled, but this is the structural-violation signal for ragged CSV.
    #[getter]
    fn ragged_row_count(&self) -> Option<usize> {
        self.inner.execution.ragged_row_count
    }

    /// Whether a CSV source ended inside a quoted field, `None` where it was
    /// not checked (non-CSV input, a scan stopped early, an older report).
    #[getter]
    fn unterminated_quote(&self) -> Option<bool> {
        self.inner.execution.unterminated_quote
    }

    /// Version of the report schema the report was written with; `0` for a
    /// document written before schema versioning (a pre-0.10 report).
    #[getter]
    fn schema_version(&self) -> u32 {
        self.inner.schema_version
    }

    /// Whether sampling was applied
    #[getter]
    fn sampling_applied(&self) -> bool {
        self.inner.execution.sampling_applied
    }

    /// Sampling ratio (1.0 = all rows analyzed)
    #[getter]
    fn sampling_ratio(&self) -> Option<f64> {
        self.inner.execution.sampling_ratio
    }

    /// Exact zero-based, half-open source row ranges, when recorded.
    #[getter]
    fn sampled_row_ranges(&self) -> Option<Vec<Vec<u64>>> {
        self.inner
            .execution
            .sampled_row_ranges
            .as_ref()
            .map(|ranges| ranges.iter().map(|range| range.to_vec()).collect())
    }

    // -- Profile data --

    /// Column-level statistics list (preserves original order)
    #[getter]
    fn column_profiles(&self) -> Vec<PyColumnProfile> {
        self.inner
            .column_profiles
            .iter()
            .map(PyColumnProfile::from)
            .collect()
    }

    /// Data quality metrics, or None when there is no assessment.
    ///
    /// `quality_status` says why: the pack was deselected, the source held
    /// nothing to measure, projection withheld every requested dimension, or
    /// the computation failed. Do not read absence as a skip.
    #[getter]
    fn quality(&self) -> Option<PyDataQualityMetrics> {
        self.inner.quality.as_ref().map(|q| PyDataQualityMetrics {
            inner: q.metrics.clone(),
            scores: Some(q.scores()),
        })
    }

    /// Overall quality score, or None.
    ///
    /// None means either that there is no assessment — see `quality_status` —
    /// or that an assessment was computed in which no dimension had anything
    /// to assess. Never a zero, and never a skip by default.
    #[getter]
    fn quality_score(&self) -> Option<f64> {
        self.inner.quality_score()
    }

    /// What happened to the quality computation, as a stable string.
    ///
    /// ``quality is None`` alone cannot say whether quality was never asked
    /// for or was asked for and broke. One of ``computed``, ``not_requested``,
    /// ``no_data``, ``withheld_by_projection``, ``failed``, or ``unrecorded``
    /// (a report loaded from a release that predates this field).
    #[getter]
    fn quality_status(&self) -> &'static str {
        match self.inner.quality_status {
            QualityAnalysisStatus::Computed => "computed",
            QualityAnalysisStatus::NotRequested => "not_requested",
            QualityAnalysisStatus::NoData => "no_data",
            QualityAnalysisStatus::WithheldByProjection => "withheld_by_projection",
            QualityAnalysisStatus::Failed { .. } => "failed",
            QualityAnalysisStatus::Unrecorded => "unrecorded",
        }
    }

    /// Metric components computed from a retained sample of the scanned rows
    /// rather than from every one of them, or None when there is no
    /// assessment.
    ///
    /// A bounded quality sample is how a profiler keeps memory flat over a
    /// large source, so a fully scanned file can still carry sampled quality
    /// numbers: ``source_exhausted`` and ``sampling_applied`` do not answer
    /// this. An empty list means every computed component saw every scanned
    /// row.
    ///
    /// None covers both ways the report cannot answer: there is no
    /// assessment, or the assessment came from a document written before
    /// dataprof recorded provenance. Either way it is not "nothing was
    /// sampled".
    ///
    /// Uniqueness appears as its two components, ``key_uniqueness`` and
    /// ``duplicate_rows``, which can differ in provenance.
    #[getter]
    fn quality_sampled_dimensions(&self) -> Option<Vec<String>> {
        self.inner
            .quality
            .as_ref()
            .and_then(QualityAssessment::sampled_dimensions)
    }

    /// Sampled components whose sampling stays out of the score: listed in
    /// ``quality_sampled_dimensions`` because an unscored part of them
    /// (accuracy's outlier fences) came from the sample, while every scored
    /// part saw every row. The flat summary writes it when non-empty, so a
    /// gate or ``compare()`` reading the summary keeps the score exact.
    /// ``None`` when there is no assessment.
    #[getter]
    fn quality_diagnostic_sampled_dimensions(&self) -> Option<Vec<String>> {
        self.inner
            .quality
            .as_ref()
            .map(QualityAssessment::diagnostic_sampled_dimensions)
    }

    /// Metric components computed from every scanned row, in the labels of
    /// ``quality_sampled_dimensions``. ``None`` when there is no assessment
    /// or its coverage is not recorded. The flat summary writes it (#1027).
    #[getter]
    fn quality_exact_dimensions(&self) -> Option<Vec<String>> {
        self.inner
            .quality
            .as_ref()
            .and_then(QualityAssessment::exact_dimensions)
    }

    /// Columns whose values no value-level quality check read, each a dict
    /// with ``column`` and ``reason`` (``"nested"``), in column order. Their
    /// nulls count toward completeness and their values toward duplicate
    /// rows; no other check reads them (#1134). An empty list means every
    /// column was checked. None when there is no assessment or the report
    /// was loaded from a document written before 0.14.
    #[getter]
    fn quality_columns_without_value_checks<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Option<Vec<Bound<'py, PyDict>>>> {
        let Some(columns) = self
            .inner
            .quality
            .as_ref()
            .and_then(QualityAssessment::columns_without_value_checks)
        else {
            return Ok(None);
        };
        columns
            .iter()
            .map(|entry| {
                let dict = PyDict::new(py);
                dict.set_item("column", &entry.column)?;
                dict.set_item("reason", entry.reason.name())?;
                Ok(dict)
            })
            .collect::<PyResult<Vec<_>>>()
            .map(Some)
    }

    /// Where the whole-source quality scores lie, when some were computed
    /// over a retained sample of the scanned rows.
    ///
    /// A dict with ``confidence_level``, ``overall_score`` and
    /// ``dimension_scores``; each interval is a dict with ``lower`` and
    /// ``upper`` on the 0-100 scale, or None for an exact dimension, an
    /// unassessed dimension, or a sampled dimension with no bound. Only
    /// dimensions that remain sampled carry an interval (the outlier
    /// component of accuracy, validity over patterned columns, approximate
    /// uniqueness past its exact limit, and the timeliness wide-table pair
    /// fallback). The intervals cover what a full scan gives and hold at once
    /// with probability ``confidence_level``.
    ///
    /// None when every score is exact, when there is no assessment, or when
    /// the report was loaded from a document that does not record bounds.
    #[getter]
    fn quality_score_bounds<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(bounds) = self
            .inner
            .quality
            .as_ref()
            .and_then(QualityAssessment::score_bounds)
        else {
            return Ok(None);
        };
        let interval = |interval: Option<ScoreInterval>| -> PyResult<Option<Bound<'py, PyDict>>> {
            interval
                .map(|interval| {
                    let dict = PyDict::new(py);
                    dict.set_item("lower", interval.lower)?;
                    dict.set_item("upper", interval.upper)?;
                    Ok(dict)
                })
                .transpose()
        };
        let dimensions = PyDict::new(py);
        for (name, dimension) in &bounds.dimension_scores {
            dimensions.set_item(name, interval(*dimension)?)?;
        }
        let dict = PyDict::new(py);
        dict.set_item("confidence_level", bounds.confidence_level)?;
        dict.set_item("overall_score", interval(bounds.overall_score)?)?;
        dict.set_item("dimension_scores", dimensions)?;
        Ok(Some(dict))
    }

    /// The error a failed quality computation reported, else None.
    ///
    /// Non-None exactly when ``quality_status == "failed"``.
    #[getter]
    fn quality_error(&self) -> Option<&str> {
        match &self.inner.quality_status {
            QualityAnalysisStatus::Failed { error } => Some(error),
            _ => None,
        }
    }

    /// How this report's measurements were defined, as a dict of named
    /// definitions such as ``{"text_length_unit": "unicode_scalar"}``.
    ///
    /// None for a report loaded from a document written before dataprof
    /// recorded it: its definitions are unknown, not the current ones. A
    /// stored report keeps the value it was written with.
    #[getter]
    fn metric_semantics<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(semantics) = &self.inner.metric_semantics else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        if let Some(unit) = semantics.text_length_unit {
            dict.set_item(
                "text_length_unit",
                match unit {
                    TextLengthUnit::UnicodeScalar => "unicode_scalar",
                },
            )?;
        }
        if let Some(tokens) = &semantics.null_tokens {
            dict.set_item("null_tokens", null_token_set_py(py, tokens)?)?;
        }
        if let Some(rule) = semantics.struct_parent_nulls {
            dict.set_item(
                "struct_parent_nulls",
                match rule {
                    StructParentNulls::Propagated => "propagated",
                },
            )?;
        }
        if let Some(count) = semantics.pattern_match_count {
            dict.set_item(
                "pattern_match_count",
                match count {
                    PatternMatchCount::Validated => "validated",
                },
            )?;
        }
        if let Some(estimator) = semantics.shape_moments {
            dict.set_item(
                "shape_moments",
                match estimator {
                    ShapeMomentEstimator::AdjustedSample => "adjusted_sample",
                },
            )?;
        }
        if let Some(rounding) = semantics.statistic_rounding {
            dict.set_item(
                "statistic_rounding",
                match rounding {
                    StatisticRounding::FourDecimalsTwelveSignificant => {
                        "four_decimals_twelve_significant"
                    }
                },
            )?;
        }
        if let Some(count) = semantics.range_rule_count {
            dict.set_item(
                "range_rule_count",
                match count {
                    RangeRuleCount::ViolatingValues => "violating_values",
                },
            )?;
        }
        if let Some(units) = semantics.key_uniqueness_units {
            dict.set_item(
                "key_uniqueness_units",
                match units {
                    KeyUniquenessUnits::NonNullValues => "non_null_values",
                },
            )?;
        }
        if let Some(units) = semantics.distinct_ratio_units {
            dict.set_item(
                "distinct_ratio_units",
                match units {
                    DistinctRatioUnits::NonNullValues => "non_null_values",
                },
            )?;
        }
        if let Some(units) = semantics.outlier_units {
            dict.set_item(
                "outlier_units",
                match units {
                    OutlierUnits::TestedValues => "tested_values",
                },
            )?;
        }
        if let Some(source) = semantics.key_column_source {
            dict.set_item(
                "key_column_source",
                match source {
                    KeyColumnSource::Declared => "declared",
                },
            )?;
        }
        if let Some(comparison) = semantics.accuracy_comparison {
            dict.set_item(
                "accuracy_comparison",
                match comparison {
                    AccuracyComparison::ExactValues => "exact_values",
                },
            )?;
        }
        if let Some(reading) = semantics.json_number_reading {
            dict.set_item(
                "json_number_reading",
                match reading {
                    JsonNumberReading::LiteralDigits => "literal_digits",
                },
            )?;
        }
        if let Some(estimator) = semantics.sampled_score_estimator {
            dict.set_item(
                "sampled_score_estimator",
                match estimator {
                    SampledScoreEstimator::PopulationWeighted => "population_weighted",
                },
            )?;
        }
        if let Some(statistics) = semantics.date_statistics {
            dict.set_item(
                "date_statistics",
                match statistics {
                    DateStatistics::EveryValue => "every_value",
                },
            )?;
        }
        if let Some(spread) = semantics.outlier_spread {
            dict.set_item(
                "outlier_spread",
                match spread {
                    OutlierSpread::NonzeroIqr => "nonzero_iqr",
                },
            )?;
        }
        if let Some(forms) = semantics.date_forms {
            dict.set_item(
                "date_forms",
                match forms {
                    DateForms::SpacedIsoDatetimes => "spaced_iso_datetimes",
                    DateForms::MinuteDatetimes => "minute_datetimes",
                    DateForms::SingleDigitDates => "single_digit_dates",
                    DateForms::MonthNameDates => "month_name_dates",
                },
            )?;
        }
        if let Some(facts) = semantics.value_facts {
            dict.set_item(
                "value_facts",
                match facts {
                    ValueFacts::ScanTallies => "scan_tallies",
                },
            )?;
        }
        if let Some(staleness) = semantics.timeliness_staleness {
            dict.set_item(
                "timeliness_staleness",
                match staleness {
                    TimelinessStaleness::DeclaredOnly => "declared_only",
                },
            )?;
        }
        if let Some(precision) = semantics.precision_scoring {
            dict.set_item(
                "precision_scoring",
                match precision {
                    PrecisionScoring::DiagnosticLiteralScale => "diagnostic_literal_scale",
                },
            )?;
        }
        if let Some(accuracy) = semantics.accuracy_scoring {
            dict.set_item(
                "accuracy_scoring",
                match accuracy {
                    AccuracyScoring::RulesOnly => "rules_only",
                },
            )?;
        }
        if let Some(completeness) = semantics.completeness_scoring {
            dict.set_item(
                "completeness_scoring",
                match completeness {
                    CompletenessScoring::CellShare => "cell_share",
                },
            )?;
        }
        if let Some(algorithm) = semantics.column_fingerprint {
            dict.set_item("column_fingerprint", algorithm.as_str())?;
        }
        if let Some(slash_consistency) = semantics.slash_date_consistency {
            dict.set_item(
                "slash_date_consistency",
                match slash_consistency {
                    SlashDateConsistency::MajorityOrder => "majority_order",
                },
            )?;
        }
        if let Some(pair_order) = semantics.temporal_pair_order {
            dict.set_item(
                "temporal_pair_order",
                match pair_order {
                    TemporalPairOrder::Timestamp => "timestamp",
                },
            )?;
        }
        Ok(Some(dict))
    }

    /// The analysis settings the report was profiled with, as a dict such as
    /// ``{"pattern_locale": "IT", "columns": {"selection": "all"},
    /// "metric_packs": ["schema", "statistics", "patterns", "quality"]}``,
    /// where ``"none"`` means no locale and a ``columns=`` selection reads
    /// ``{"selection": "listed", "names": [...]}``. ``temporal_pairs`` lists
    /// the declared pairs as ``{"start": ..., "end": ...}``, sorted, each
    /// once. ``metric_packs`` and ``temporal_pairs`` are absent from a report
    /// written before 0.14.
    ///
    /// None for a report loaded from a document written before dataprof
    /// recorded them: the settings are unknown, not the defaults.
    #[getter]
    fn analysis_settings<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(settings) = &self.inner.analysis_settings else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        // The serialized spelling, so Python reads what the document holds.
        let locale = serde_json::to_value(settings.pattern_locale).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
        })?;
        dict.set_item("pattern_locale", locale.as_str())?;
        let columns = PyDict::new(py);
        match &settings.columns {
            dataprof::ColumnSelection::All => columns.set_item("selection", "all")?,
            dataprof::ColumnSelection::Listed { names, .. } => {
                columns.set_item("selection", "listed")?;
                columns.set_item("names", names.clone())?;
            }
            // Required by `#[non_exhaustive]`; every variant is spelled above.
            other => {
                return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "unknown column selection {other:?}"
                )));
            }
        }
        dict.set_item("columns", columns)?;
        // Absent, as in the document, when the report did not record them.
        if let Some(packs) = &settings.metric_packs {
            let names: Vec<String> = packs.iter().map(ToString::to_string).collect();
            dict.set_item("metric_packs", names)?;
        }
        if let Some(pairs) = &settings.temporal_pairs {
            let list = pyo3::types::PyList::empty(py);
            for pair in pairs {
                let item = PyDict::new(py);
                item.set_item("start", &pair.start)?;
                item.set_item("end", &pair.end)?;
                list.append(item)?;
            }
            dict.set_item("temporal_pairs", list)?;
        }
        if !settings.unique_count_exact_limits.is_empty() {
            dict.set_item(
                "unique_count_exact_limits",
                &settings.unique_count_exact_limits,
            )?;
        }
        if let Some(keys) = &settings.unique_keys {
            let item = PyDict::new(py);
            item.set_item("groups", &keys.groups)?;
            item.set_item("exact_limit", keys.exact_limit)?;
            dict.set_item("unique_keys", item)?;
        }
        Ok(Some(dict))
    }

    /// Repeat counts and samples for explicitly requested key groups.
    #[getter]
    fn struct_parent_null_columns(&self) -> Vec<String> {
        self.inner
            .struct_parent_null_columns
            .iter()
            .cloned()
            .collect()
    }

    #[getter]
    fn composite_keys<'py>(&self, py: Python<'py>) -> PyResult<Option<Vec<Bound<'py, PyDict>>>> {
        self.inner
            .composite_keys
            .as_ref()
            .map(|keys| {
                keys.iter()
                    .map(|key| {
                        let item = PyDict::new(py);
                        item.set_item("columns", &key.columns)?;
                        item.set_item("rows_counted", key.rows_counted)?;
                        item.set_item("rows_skipped_all_null", key.rows_skipped_all_null)?;
                        item.set_item("distinct_keys", key.distinct_keys)?;
                        item.set_item("repeated_rows", key.repeated_rows)?;
                        item.set_item("distinct_repeated_keys", key.distinct_repeated_keys)?;
                        item.set_item("is_exact", key.is_exact)?;
                        item.set_item("sample_repeated_keys", &key.sample_repeated_keys)?;
                        if key.slash_order_conflict {
                            item.set_item("slash_order_conflict", true)?;
                        }
                        if let Some(survives) = key.repeat_survives_slash_order {
                            item.set_item("repeat_survives_slash_order", survives)?;
                        }
                        Ok(item)
                    })
                    .collect()
            })
            .transpose()
    }

    /// The dataprof build that produced the report, as a dict with
    /// ``version`` and, where the build recorded them, ``commit`` and
    /// ``dirty``.
    ///
    /// None for a report loaded from a document written before dataprof
    /// recorded it. A stored report keeps the value it was written with.
    #[getter]
    fn generator<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(generator) = &self.inner.generator else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        dict.set_item("version", &generator.version)?;
        if let Some(commit) = &generator.commit {
            dict.set_item("commit", commit)?;
        }
        if let Some(dirty) = generator.dirty {
            dict.set_item("dirty", dirty)?;
        }
        Ok(Some(dict))
    }

    /// Which data the report describes, as a dict with ``version`` where the
    /// caller supplied one, ``http`` (``etag``, ``last_modified``, ``pinned``)
    /// when read over HTTP, and ``content_sha256`` (lowercase hex SHA-256 of
    /// raw file bytes) when a local file was hashed in full.
    ///
    /// None when nothing was recorded. A stored report keeps the value it was
    /// written with.
    #[getter]
    fn source_identity<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(identity) = &self.inner.source_identity else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        if let Some(version) = &identity.version {
            dict.set_item("version", version)?;
        }
        if let Some(http) = &identity.http {
            let http_dict = PyDict::new(py);
            if let Some(etag) = &http.etag {
                http_dict.set_item("etag", etag)?;
            }
            if let Some(last_modified) = &http.last_modified {
                http_dict.set_item("last_modified", last_modified)?;
            }
            http_dict.set_item("pinned", http.pinned)?;
            dict.set_item("http", http_dict)?;
        }
        if let Some(content_sha256) = &identity.content_sha256 {
            dict.set_item("content_sha256", content_sha256)?;
        }
        Ok(Some(dict))
    }

    /// How a CSV source was split into fields, as a dict: ``delimiter``, and
    /// ``delimiter_detection`` when detection chose it (``delimiter``,
    /// ``header_fields``, and ``runner_up`` or ``unlisted_delimiter`` when
    /// the choice was not clear).
    ///
    /// None for a source that is not CSV, and for a report written before
    /// dataprof recorded it.
    #[getter]
    fn csv_metadata<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(metadata) = self.inner.data_source.csv_metadata() else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        dict.set_item("delimiter", &metadata.delimiter)?;
        if let Some(encoding) = metadata.encoding {
            dict.set_item("encoding", encoding.name())?;
        }
        if let Some(detection) = &metadata.delimiter_detection {
            let detected = PyDict::new(py);
            detected.set_item("delimiter", &detection.delimiter)?;
            detected.set_item("header_fields", detection.header_fields)?;
            if let Some(runner_up) = &detection.runner_up {
                detected.set_item("runner_up", runner_up)?;
            }
            if let Some(unlisted) = &detection.unlisted_delimiter {
                detected.set_item("unlisted_delimiter", unlisted)?;
            }
            dict.set_item("delimiter_detection", detected)?;
        }
        Ok(Some(dict))
    }

    /// Record the caller's version of the source on a report just profiled.
    ///
    /// Internal: the Python entry points that take ``source_version=`` call
    /// it before the report is handed out.
    fn _record_source_version(&mut self, version: String) {
        self.inner
            .source_identity
            .get_or_insert_with(SourceIdentity::default)
            .version = Some(version);
    }

    /// Per-column semantic-hint binding evidence.
    ///
    /// Empty unless positive/identifier/temporal hints were supplied. Each entry
    /// is a dict with `column`, `kind`, `checked_values`, `matched_values`, and
    /// `exact` (whether the counts cover every row or a sample).
    #[getter]
    fn semantic_hint_bindings<'py>(&self, py: Python<'py>) -> PyResult<Vec<Bound<'py, PyDict>>> {
        self.inner
            .semantic_hint_bindings
            .iter()
            .map(|b| {
                let dict = PyDict::new(py);
                dict.set_item("column", &b.column)?;
                dict.set_item(
                    "kind",
                    match b.kind {
                        SemanticHintKind::Positive => "positive",
                        SemanticHintKind::Identifier => "identifier",
                        SemanticHintKind::Temporal => "temporal",
                        SemanticHintKind::TemporalPair => "temporal_pair",
                    },
                )?;
                dict.set_item("checked_values", b.checked_values)?;
                dict.set_item("matched_values", b.matched_values)?;
                dict.set_item("exact", b.exact)?;
                Ok(dict)
            })
            .collect()
    }

    /// Export as JSON string
    fn to_json(&self) -> PyResult<String> {
        self.inner.to_json().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {}", e))
        })
    }

    /// Read the canonical Rust document with the runtime's compatibility rules.
    #[staticmethod]
    fn from_json(text: &str) -> PyResult<Self> {
        serde_json::from_str(text).map(Self::new).map_err(|e| {
            pyo3::exceptions::PyValueError::new_err(format!("Invalid report document: {e}"))
        })
    }

    /// Evaluate a quality policy with the runtime gate and return its result
    /// document as JSON. `ProfileReport.check()` validates the keywords first,
    /// so an error here means the two layers disagree on a policy rule.
    #[pyo3(signature = (
        *,
        min_rows = None,
        min_quality_score = None,
        min_dimension_scores = Vec::new(),
        max_null_percentage = Vec::new(),
        max_null_percentage_any = None,
        max_null_count = Vec::new(),
        max_null_count_any = None,
        max_invalid_percentage = Vec::new(),
        max_invalid_count = Vec::new(),
        max_duplicate_rows = None,
        unique_columns = Vec::new(),
        unique_keys = Vec::new(),
        max_date_age = Vec::new(),
        max_date_gap = Vec::new(),
        min_value = Vec::new(),
        max_value = Vec::new(),
        column_types = Vec::new(),
        require_quality = false,
        require_dimensions = Vec::new(),
        scope = "full_source",
        baseline = None,
        allow_missing_baseline = false,
        max_quality_score_drop = None,
        max_dimension_score_drops = Vec::new(),
        max_null_percentage_increase = Vec::new(),
        max_null_percentage_increase_any = None,
        max_null_count_increase = Vec::new(),
        max_null_count_increase_any = None,
        forbid_value_changes = Vec::new(),
        forbid_date_regression = Vec::new(),
        max_date_lag_increase = Vec::new(),
        max_unchanged_days = None,
        max_distinct_drop = Vec::new(),
        max_distinct_drop_any = None,
        max_row_count_drop = None,
        max_row_count_growth = None,
        require_columns = Vec::new(),
        forbid_removed_columns = false,
        forbid_added_columns = false,
        forbid_findings = Vec::new(),
        timeliness_clock = "fixed",
    ))]
    #[allow(clippy::too_many_arguments)]
    fn quality_gate_json(
        &self,
        min_rows: Option<usize>,
        min_quality_score: Option<f64>,
        min_dimension_scores: Vec<(String, f64)>,
        max_null_percentage: Vec<(String, f64)>,
        max_null_percentage_any: Option<f64>,
        max_null_count: Vec<(String, usize)>,
        max_null_count_any: Option<usize>,
        max_invalid_percentage: Vec<(String, f64)>,
        max_invalid_count: Vec<(String, usize)>,
        max_duplicate_rows: Option<usize>,
        unique_columns: Vec<String>,
        unique_keys: Vec<Vec<String>>,
        max_date_age: Vec<(String, u32)>,
        max_date_gap: Vec<(String, u32)>,
        min_value: Vec<(String, f64)>,
        max_value: Vec<(String, f64)>,
        column_types: Vec<(String, String)>,
        require_quality: bool,
        require_dimensions: Vec<String>,
        scope: &str,
        baseline: Option<DeltaInput<'_>>,
        allow_missing_baseline: bool,
        max_quality_score_drop: Option<f64>,
        max_dimension_score_drops: Vec<(String, f64)>,
        max_null_percentage_increase: Vec<(String, f64)>,
        max_null_percentage_increase_any: Option<f64>,
        max_null_count_increase: Vec<(String, usize)>,
        max_null_count_increase_any: Option<usize>,
        forbid_value_changes: Vec<String>,
        forbid_date_regression: Vec<String>,
        max_date_lag_increase: Vec<(String, u32)>,
        max_unchanged_days: Option<u32>,
        max_distinct_drop: Vec<(String, f64)>,
        max_distinct_drop_any: Option<f64>,
        max_row_count_drop: Option<f64>,
        max_row_count_growth: Option<f64>,
        require_columns: Vec<String>,
        forbid_removed_columns: bool,
        forbid_added_columns: bool,
        forbid_findings: Vec<String>,
        timeliness_clock: &str,
    ) -> PyResult<String> {
        let value_error = pyo3::exceptions::PyValueError::new_err::<String>;
        let dimension = |name: &str| name.parse::<QualityDimension>().map_err(value_error);
        let mut policy = QualityPolicy::new()
            .scope(scope.parse().map_err(value_error)?)
            .timeliness_clock(timeliness_clock.parse().map_err(value_error)?);
        if let Some(min) = min_rows {
            policy = policy.min_rows(min);
        }
        if let Some(min) = min_quality_score {
            policy = policy.min_quality_score(min);
        }
        for (name, min) in &min_dimension_scores {
            policy = policy.min_dimension_score(dimension(name)?, *min);
        }
        for (column, max) in max_null_percentage {
            policy = policy.max_null_percentage(column, max);
        }
        if let Some(max) = max_null_percentage_any {
            policy = policy.max_null_percentage_any(max);
        }
        for (column, max) in max_null_count {
            policy = policy.max_null_count(column, max);
        }
        if let Some(max) = max_null_count_any {
            policy = policy.max_null_count_any(max);
        }
        for (column, max) in max_invalid_percentage {
            policy = policy.max_invalid_percentage(column, max);
        }
        for (column, max) in max_invalid_count {
            policy = policy.max_invalid_count(column, max);
        }
        if let Some(max) = max_duplicate_rows {
            policy = policy.max_duplicate_rows(max);
        }
        if !unique_columns.is_empty() {
            policy = policy.unique_columns(unique_columns);
        }
        policy = policy.unique_keys(unique_keys);
        for (column, days) in max_date_age {
            policy = policy.max_date_age(column, days);
        }
        for (column, days) in max_date_gap {
            policy = policy.max_date_gap(column, days);
        }
        for (column, min) in min_value {
            policy = policy.min_value(column, min);
        }
        for (column, max) in max_value {
            policy = policy.max_value(column, max);
        }
        for (column, type_name) in &column_types {
            let expected = dataprof::DataType::from_name(type_name).ok_or_else(|| {
                value_error(format!(
                    "column_types for `{column}`: unknown type {type_name:?}. \
                     Valid: string, identifier, integer, float, date, boolean, nested"
                ))
            })?;
            policy = policy.column_type(column, expected);
        }
        if require_quality {
            policy = policy.require_quality();
        }
        for name in &require_dimensions {
            policy = policy.require_dimension(dimension(name)?);
        }
        if let Some(points) = max_quality_score_drop {
            policy = policy.max_quality_score_drop(points);
        }
        for (name, points) in &max_dimension_score_drops {
            policy = policy.max_dimension_score_drop(dimension(name)?, *points);
        }
        for (column, points) in max_null_percentage_increase {
            policy = policy.max_null_percentage_increase(column, points);
        }
        if let Some(points) = max_null_percentage_increase_any {
            policy = policy.max_null_percentage_increase_any(points);
        }
        for (column, nulls) in max_null_count_increase {
            policy = policy.max_null_count_increase(column, nulls);
        }
        if let Some(nulls) = max_null_count_increase_any {
            policy = policy.max_null_count_increase_any(nulls);
        }
        policy = policy.forbid_value_changes(forbid_value_changes);
        policy = policy.forbid_date_regression(forbid_date_regression);
        for (column, days) in max_date_lag_increase {
            policy = policy.max_date_lag_increase(column, days);
        }
        if let Some(days) = max_unchanged_days {
            policy = policy.max_unchanged_days(days);
        }
        for (column, percent) in max_distinct_drop {
            policy = policy.max_distinct_drop(column, percent);
        }
        if let Some(percent) = max_distinct_drop_any {
            policy = policy.max_distinct_drop_any(percent);
        }
        if let Some(percent) = max_row_count_drop {
            policy = policy.max_row_count_drop(percent);
        }
        if let Some(percent) = max_row_count_growth {
            policy = policy.max_row_count_growth(percent);
        }
        if !require_columns.is_empty() {
            policy = policy.require_columns(require_columns);
        }
        if forbid_removed_columns {
            policy = policy.forbid_removed_columns();
        }
        if forbid_added_columns {
            policy = policy.forbid_added_columns();
        }
        if !forbid_findings.is_empty() {
            policy = policy.forbid_findings(
                forbid_findings
                    .iter()
                    .map(|code| code.parse::<dataprof::FindingCode>())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(value_error)?,
            );
        }
        let result = match baseline {
            Some(baseline) => policy.evaluate_against(&self.inner, &baseline.side("check()")?),
            None if allow_missing_baseline => policy.evaluate_first_run(&self.inner),
            None => policy.evaluate(&self.inner),
        }
        .map_err(|e| value_error(e.to_string()))?;
        serde_json::to_string(&result).map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
        })
    }

    /// Return a copy of this report prepared for promotion as the next baseline
    /// after passing against `baseline` (#1533, #1546).
    fn for_promotion(&self, baseline: DeltaInput) -> PyResult<Self> {
        let side = baseline.side("for_promotion()")?;
        Ok(Self::new(self.inner.for_promotion(&side)))
    }

    /// The findings document under these thresholds, as JSON (#909).
    /// `ProfileReport.findings()` converts it into its result classes.
    fn findings_json(
        &self,
        null_heavy_percentage: f64,
        mixed_types_percentage: f64,
    ) -> PyResult<String> {
        let policy = dataprof::FindingPolicy::new()
            .null_heavy_percentage(null_heavy_percentage)
            .mixed_types_percentage(mixed_types_percentage);
        findings_document(policy.evaluate(&self.inner))
    }

    /// Compatibility summary; the runtime owns both its producer and schema.
    fn summary_json(&self) -> PyResult<String> {
        self.inner.summary_json().map_err(|e| {
            pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
        })
    }

    fn __repr__(&self) -> String {
        format!(
            "ProfileReport(source='{}', rows={}, columns={}, time={}ms, quality={:?})",
            self.inner.data_source.identifier(),
            self.inner.execution.rows_processed,
            self.inner.execution.columns_detected,
            self.inner.execution.scan_time_ms,
            self.inner.quality_score(),
        )
    }
}

/// The findings document for the facts of a report loaded from a flat
/// summary, which has no native report behind it (#909): the same rules as
/// `ProfileReport.findings_json`, over what the summary recorded.
#[pyfunction]
pub fn findings_from_input_json(
    input: &str,
    null_heavy_percentage: f64,
    mixed_types_percentage: f64,
) -> PyResult<String> {
    let input = dataprof::FindingsInput::from_json(input).map_err(|e| {
        pyo3::exceptions::PyValueError::new_err(format!(
            "findings(): the report's facts cannot be read: {e}"
        ))
    })?;
    let policy = dataprof::FindingPolicy::new()
        .null_heavy_percentage(null_heavy_percentage)
        .mixed_types_percentage(mixed_types_percentage);
    findings_document(policy.evaluate_input(&input))
}

/// Every findings code, in the order findings of equal severity sort in.
/// `check(forbid_findings=...)` validates the names against it.
#[pyfunction]
pub fn finding_codes() -> Vec<String> {
    dataprof::FindingCode::ALL
        .iter()
        .map(ToString::to_string)
        .collect()
}

/// The components carrying signal that neither coverage list of a flat
/// summary's `quality` object names, read by the rule `compare()` applies to
/// the summary (#1027). Empty for a summary that records no exact list.
#[pyfunction]
pub fn summary_unlisted_components(quality: &str) -> PyResult<Vec<String>> {
    dataprof::ReportSide::summary_quality_unlisted_components(quality).map_err(|e| {
        pyo3::exceptions::PyValueError::new_err(format!(
            "findings(): the summary's quality cannot be read: {e}"
        ))
    })
}

fn findings_document(
    result: Result<dataprof::FindingsResult, dataprof::FindingPolicyError>,
) -> PyResult<String> {
    let result = result.map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    serde_json::to_string(&result).map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
    })
}

/// One side of `report_delta_json`: a native report, or the flat summary of
/// a report loaded from one, as JSON.
#[derive(FromPyObject)]
pub enum DeltaInput<'py> {
    Native(PyRef<'py, PyProfileReport>),
    Summary(String),
}

impl DeltaInput<'_> {
    /// The side the delta reads; `caller` names the API in the error.
    fn side(&self, caller: &str) -> PyResult<dataprof::ReportSide> {
        match self {
            Self::Native(report) => Ok(dataprof::ReportSide::from_report(&report.inner)),
            Self::Summary(text) => dataprof::ReportSide::from_summary_json(text).map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!(
                    "{caller}: the flat summary cannot be compared: {e}"
                ))
            }),
        }
    }
}

/// Compare two reports with the runtime delta and return its document as
/// JSON. `ProfileReport.compare()` converts it into the dict it returns.
#[pyfunction]
pub fn report_delta_json(a: DeltaInput<'_>, b: DeltaInput<'_>) -> PyResult<String> {
    let delta = dataprof::ReportDelta::between_sides(&a.side("compare()")?, &b.side("compare()")?);
    serde_json::to_string(&delta).map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
    })
}

/// Decode and canonicalize a `metric_semantics.null_tokens` JSON value
/// through the Rust [`NullTokenSet`] reader so Python's flat summary loader
/// enforces the same validation contract as the canonical Rust reader.
#[pyfunction]
pub fn decode_null_tokens_json(text: &str) -> PyResult<String> {
    let parsed: NullTokenSet = serde_json::from_str(text).map_err(|e| {
        pyo3::exceptions::PyValueError::new_err(format!("metric_semantics.null_tokens: {e}"))
    })?;
    serde_json::to_string(&parsed).map_err(|e| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("JSON serialization failed: {e}"))
    })
}

/// Convert a validated [`NullTokenSet`] into `"common_markers"` or a fresh
/// nested Python dict matching its canonical JSON representation.
fn null_token_set_py(py: Python<'_>, tokens: &NullTokenSet) -> PyResult<Py<PyAny>> {
    match tokens {
        NullTokenSet::CommonMarkers => Ok("common_markers".into_pyobject(py)?.unbind().into_any()),
        _ => {
            let encoded = serde_json::to_string(tokens).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("null_tokens: {e}"))
            })?;
            Ok(py
                .import("json")?
                .call_method1("loads", (encoded,))?
                .unbind())
        }
    }
}

/// The timeliness clock as the object the Rust summary writes (#903).
fn timeliness_clock_dict(py: Python<'_>, clock: &dataprof::TimelinessClock) -> PyResult<Py<PyAny>> {
    let value = serde_json::to_string(clock)
        .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(format!("timeliness clock: {e}")))?;
    Ok(py.import("json")?.call_method1("loads", (value,))?.unbind())
}

fn contribution_rule_dict(
    py: Python<'_>,
    rule: &std::collections::BTreeMap<String, ContributionRuleValue>,
) -> PyResult<Py<PyAny>> {
    let rule_dict = PyDict::new(py);
    for (key, value) in rule {
        match value {
            ContributionRuleValue::Bool(v) => rule_dict.set_item(key, *v)?,
            ContributionRuleValue::Int(v) => rule_dict.set_item(key, *v)?,
            ContributionRuleValue::Float(v) => rule_dict.set_item(key, *v)?,
            ContributionRuleValue::Text(v) => rule_dict.set_item(key, v)?,
            ContributionRuleValue::TextList(v) => rule_dict.set_item(key, v.as_slice())?,
            other => {
                let encoded = serde_json::to_string(other).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "contribution rule value: {e}"
                    ))
                })?;
                let loaded = py.import("json")?.call_method1("loads", (encoded,))?;
                rule_dict.set_item(key, loaded)?;
            }
        }
    }
    Ok(rule_dict.unbind().into_any())
}

fn contribution_coverage_py(py: Python<'_>, coverage: ContributionCoverage) -> PyResult<Py<PyAny>> {
    match coverage {
        ContributionCoverage::Complete => Ok("complete".into_pyobject(py)?.unbind().into_any()),
        ContributionCoverage::Sampled {
            sample_size,
            population,
        } => {
            let inner = PyDict::new(py);
            inner.set_item("sample_size", sample_size)?;
            inner.set_item("population", population)?;
            let outer = PyDict::new(py);
            outer.set_item("sampled", inner)?;
            Ok(outer.unbind().into_any())
        }
    }
}

/// Convert a dimension's `contributions` list into Python dicts matching the
/// serialized report schema.
fn contributions_list(
    py: Python<'_>,
    contributions: &[QualityContribution],
) -> PyResult<Py<PyAny>> {
    let items = PyList::empty(py);
    for entry in contributions {
        let dict = PyDict::new(py);
        dict.set_item("column", entry.column.as_deref())?;
        dict.set_item("component", &entry.component)?;
        dict.set_item("checked", entry.checked)?;
        dict.set_item("failing", entry.failing)?;
        dict.set_item("scored", entry.scored)?;
        dict.set_item("rule", contribution_rule_dict(py, &entry.rule)?)?;
        dict.set_item("coverage", contribution_coverage_py(py, entry.coverage)?)?;
        items.append(dict)?;
    }
    Ok(items.unbind().into_any())
}
