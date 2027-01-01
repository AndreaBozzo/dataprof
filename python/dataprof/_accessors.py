"""Shared read-only report views over native or restored values.

Backings only supply values through ``_Accessor.get``. Public accessors, nested
object construction, and removed-name handling are implemented here once.
Native readers never serialize: their floats keep the extension's precision.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Generic, NoReturn, Protocol, TypeVar, overload

from ._dataprof import DataQualityMetrics as _NativeQuality, FlatSummary as _FlatSummary
from ._report_schema import _QUALITY_DIMENSIONS


class _Accessor(Protocol):
    """Read a named value; nested records are accessors, never public views.

    ``None`` is a value, not a missing-value sentinel. Backings handle their
    own layout and legacy defaults before supplying values to a view.
    """

    def get(self, name: str) -> Any: ...


class _NativeAccessor:
    """Read the extension without rounding, copying documents, or recomputing metrics."""

    def __init__(self, value: Any):
        self._value = value

    def get(self, name: str) -> Any:
        value = getattr(self._value, name)
        if name in ("overall_quality_score", "assessed_dimensions", "dimension_scores"):
            return value()
        if name == "quality":
            return None if value is None else _NativeAccessor(value)
        if name in ("column_profiles", "patterns"):
            return None if value is None else [_NativeAccessor(item) for item in value]
        return value


def _copy_collections(value: Any) -> Any:
    """Detach JSON containers while preserving nested accessor objects."""
    if isinstance(value, dict):
        return {key: _copy_collections(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_copy_collections(item) for item in value]
    return value


class _MappingAccessor:
    """Read normalized stored values; unknown fields are not exposed as attributes."""

    def __init__(self, values: dict[str, Any]):
        self._values = _copy_collections(values)

    def get(self, name: str) -> Any:
        return _copy_collections(self._values.get(name))


class _View:
    __slots__ = ("_accessor",)

    def __init__(self, accessor: _Accessor):
        self._accessor = accessor


_T = TypeVar("_T")


class _Field(Generic[_T]):
    """A read-only field whose implementation is independent of its backing."""

    def __init__(self, *, section: str | None = None):
        self._document_section = section

    def __set_name__(self, owner: type, name: str) -> None:
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type | None = None) -> _Field[_T]: ...
    @overload
    def __get__(self, instance: _View, owner: type | None = None) -> _T: ...
    def __get__(self, instance: _View | None, owner: type | None = None) -> _T | _Field[_T]:
        return self if instance is None else instance._accessor.get(self._name)

    def __set__(self, instance: _View, value: Any) -> NoReturn:
        raise AttributeError(f"attribute {self._name!r} is read-only")


class _ExactField(_Field[dict[str, int | Decimal] | None]):
    """`ColumnProfile.exact` as Python numbers (#1038).

    Backings store the canonical decimal strings of the report. An integral
    value of an integer column reads as ``int``; every other value, a decimal
    column's and an integer column's fractional median or quartile, as
    ``Decimal``, exactly.
    """

    def __get__(self, instance: Any, owner: type | None = None) -> Any:
        if instance is None:
            return self
        values = instance._accessor.get(self._name)
        if values is None:
            return None
        integer = instance.data_type == "integer"
        exact: dict[str, int | Decimal] = {}
        for key, text in values.items():
            # A stored document may write an absent statistic as null.
            if text is None:
                continue
            value = Decimal(text)
            exact[key] = int(value) if integer and value == value.to_integral_value() else value
        return exact


class Pattern(_View):
    """Detected pattern evidence shared by live and restored column views."""

    __slots__ = ()

    name = _Field[str]()
    regex = _Field[str]()
    match_count = _Field[int]()
    match_percentage = _Field[float]()
    category = _Field[str]()
    confidence = _Field[float]()

    def __repr__(self) -> str:
        return f"Pattern(name={self.name!r}, match_percentage={self.match_percentage!r})"


class ColumnProfile(_View):
    """Column statistics, with the same read-only accessors for either backing.

    Native floats retain full precision. Restored values retain the precision
    of their serialized document; absent measurements remain ``None``.
    """

    __slots__ = ()

    name = _Field[str]()
    data_type = _Field[str]()
    total_count = _Field[int]()
    null_count = _Field[int]()
    unique_count = _Field[int | None]()
    unique_count_is_approximate = _Field[bool | None]()
    invalid_count = _Field[int | None]()
    type_homogeneity = _Field[dict[str, int] | None]()
    locale_number_count = _Field[int | None]()
    zero_padded_count = _Field[int | None]()
    dot_grouped_count = _Field[int | None]()
    date_formats = _Field[dict[str, int] | None]()
    has_native_dates = _Field[bool]()
    numeric_date_count = _Field[int | None]()
    numeric_date_form = _Field[str | None]()
    pattern_values_checked = _Field[int | None]()
    native_type = _Field[dict[str, str] | None]()
    value_counts = _Field[dict[str, Any] | None]()
    value_bounds = _Field[dict[str, Any] | None]()
    fingerprint = _Field[str | None]()
    null_percentage = _Field[float | None]()
    #: Distinct-value ratio over non-null values
    #: (``unique_count / (total_count - null_count)``), or ``None`` when
    #: distinct values were not counted or the column has no non-null values.
    uniqueness_ratio = _Field[float | None]()
    min = _Field[float | None](section="stats")
    max = _Field[float | None](section="stats")
    mean = _Field[float | None](section="stats")
    std_dev = _Field[float | None](section="stats")
    variance = _Field[float | None](section="stats")
    median = _Field[float | None](section="stats")
    mode = _Field[float | None](section="stats")
    skewness = _Field[float | None](section="stats")
    kurtosis = _Field[float | None](section="stats")
    coefficient_of_variation = _Field[float | None](section="stats")
    quartiles = _Field[dict[str, float | None] | None](section="stats")
    is_approximate = _Field[bool | None](section="stats")
    outlier_count = _Field[int | None](section="stats")
    #: The order statistics exactly, on an integer or decimal column: ``min``,
    #: ``max``, ``median``, ``q1``, ``q2``, ``q3`` and ``mode`` where the float
    #: field of the same name is present. ``None`` on a float column.
    exact = _ExactField(section="stats")
    min_length = _Field[int | None](section="stats")
    max_length = _Field[int | None](section="stats")
    avg_length = _Field[float | None](section="stats")
    true_count = _Field[int | None](section="stats")
    false_count = _Field[int | None](section="stats")
    true_ratio = _Field[float | None](section="stats")
    min_datetime = _Field[str | None](section="stats")
    max_datetime = _Field[str | None](section="stats")
    duration_days = _Field[float | None](section="stats")
    year_distribution = _Field[dict[str, int] | None](section="stats")
    month_distribution = _Field[dict[str, int] | None](section="stats")
    day_of_week_distribution = _Field[dict[str, int] | None](section="stats")
    hour_distribution = _Field[dict[str, int] | None](section="stats")
    slash_date_order = _Field[str | None](section="stats")
    largest_gap = _Field[dict[str, Any] | None](section="stats")

    @property
    def patterns(self) -> list[Pattern] | None:
        patterns = self._accessor.get("patterns")
        return None if patterns is None else [Pattern(pattern) for pattern in patterns]

    def __repr__(self) -> str:
        nulls = "n/a" if self.null_percentage is None else f"{self.null_percentage:.1f}%"
        parts = [f"name='{self.name}'", f"type='{self.data_type}'", f"nulls={nulls}"]
        if self.unique_count is not None:
            parts.append(f"unique={self.unique_count}")
        if self.mean is not None:
            parts.append(f"mean={self.mean:.4f}")
        elif self.avg_length is not None:
            parts.append(f"avg_len={self.avg_length:.4f}")
        elif self.true_count is not None:
            parts.append(f"true={self.true_count}({(self.true_ratio or 0.0) * 100:.0f}%)")
        return f"ColumnProfile({', '.join(parts)})"


class QualityContribution(_View):
    """One checked component behind a quality dimension score.

    Read-only view shared by live and restored reports.
    """

    __slots__ = ()

    column = _Field[str | None]()
    component = _Field[str]()
    checked = _Field[int]()
    failing = _Field[int]()
    scored = _Field[bool]()
    rule = _Field[dict[str, Any]]()
    coverage = _Field[str | dict[str, Any]]()

    def _to_dict(self) -> dict[str, Any]:
        return {
            "column": self.column,
            "component": self.component,
            "checked": self.checked,
            "failing": self.failing,
            "scored": self.scored,
            "rule": self.rule,
            "coverage": self.coverage,
        }

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, QualityContribution):
            return NotImplemented
        return self._to_dict() == other._to_dict()

    def __repr__(self) -> str:
        return (
            f"QualityContribution(column={self.column!r}, component={self.component!r}, "
            f"failing={self.failing}, checked={self.checked}, scored={self.scored})"
        )


class DataQualityMetrics(_View):
    """Quality evidence and scores read through one backing-independent surface."""

    __slots__ = ()

    completeness = _Field[dict[str, Any] | None]()
    consistency = _Field[dict[str, Any] | None]()
    uniqueness = _Field[dict[str, Any] | None]()
    accuracy = _Field[dict[str, Any] | None]()
    timeliness = _Field[dict[str, Any] | None]()
    validity = _Field[dict[str, Any] | None]()
    precision = _Field[dict[str, Any] | None]()
    low_sample_warning = _Field[bool]()
    score_weights = _Field[dict[str, float]]()

    def __getattr__(self, name: str) -> NoReturn:
        # #509's removed names and migration hints remain owned by the native
        # type. Both public backings use this one path; no parallel name list.
        _NativeQuality._attribute_error(name)

    def overall_quality_score(self) -> float | None:
        return self._accessor.get("overall_quality_score")

    def assessed_dimensions(self) -> list[str]:
        return self._accessor.get("assessed_dimensions")

    def dimension_scores(self) -> dict[str, float | None]:
        return self._accessor.get("dimension_scores")

    @overload
    def contributions(
        self, dimension: None = None
    ) -> dict[str, list[QualityContribution] | None]: ...
    @overload
    def contributions(self, dimension: str) -> list[QualityContribution] | None: ...
    def contributions(
        self, dimension: str | None = None
    ) -> list[QualityContribution] | None | dict[str, list[QualityContribution] | None]:
        """Per-component contributions behind a dimension's score.

        Pass a dimension name (such as ``"timeliness"``) to get its list of
        ``QualityContribution`` objects, or ``None`` when the dimension was not
        assessed or the report predates contributions. Omit ``dimension`` to get
        a mapping across all seven dimensions. Raises ``ValueError`` for an
        unknown dimension name.
        """
        if dimension is None:
            return {dim: self.contributions(dim) for dim in _QUALITY_DIMENSIONS}
        if not isinstance(dimension, str) or dimension not in _QUALITY_DIMENSIONS:
            valid = ", ".join(_QUALITY_DIMENSIONS)
            raise ValueError(f"Unknown quality dimension {dimension!r}; expected one of: {valid}")
        block = getattr(self, dimension)
        if not isinstance(block, dict) or "contributions" not in block:
            return None
        entries = block["contributions"]
        if entries is None:
            return None
        return [QualityContribution(_MappingAccessor(entry)) for entry in entries]

    def __str__(self) -> str:
        score = self.overall_quality_score()
        if score is None:
            return "DataQualityMetrics(not assessed)"
        parts = [f"score={score:.1f}%"]
        scores = self.dimension_scores()
        for dimension in ("completeness", "consistency", "uniqueness"):
            value = scores.get(dimension)
            if value is not None:
                parts.append(f"{dimension}={value:.1f}%")
        return f"DataQualityMetrics({', '.join(parts)})"

    def __repr__(self) -> str:
        value = self.overall_quality_score()
        score = "n/a" if value is None else f"{value:.1f}%"
        return (
            f"DataQualityMetrics(score={score}, "
            f"assessed=[{', '.join(self.assessed_dimensions())}], "
            f"low_sample_warning={str(self.low_sample_warning).lower()})"
        )


class _ReportView(_View):
    """The sole attribute surface consumed by ProfileReport's public methods."""

    __slots__ = ("flat_summary",)

    def __init__(self, accessor: _Accessor, flat_summary: _FlatSummary | None = None):
        super().__init__(accessor)
        #: The decoded flat summary behind this view, `None` for any other report.
        self.flat_summary = flat_summary

    id = _Field[str | None]()
    timestamp = _Field[str | None]()
    source = _Field[str]()
    source_type = _Field[str]()
    source_format = _Field[str | None]()
    columns_declared = _Field[bool | None]()
    modified_at = _Field[str | None]()
    engine = _Field[str | None]()
    rows_processed = _Field[int]()
    columns_detected = _Field[int]()
    scan_time_ms = _Field[int]()
    source_exhausted = _Field[bool]()
    truncation_reason = _Field[str | None]()
    bytes_consumed = _Field[int | None]()
    throughput_rows_sec = _Field[float | None]()
    memory_peak_mb = _Field[float | None]()
    error_count = _Field[int]()
    ragged_row_count = _Field[int | None]()
    unterminated_quote = _Field[bool | None]()
    nested_records = _Field[dict[str, Any] | None]()
    schema_version = _Field[int]()
    sampling_applied = _Field[bool]()
    sampling_ratio = _Field[float | None]()
    sampled_row_ranges = _Field[list[list[int]] | None]()
    recovery_events = _Field[list[dict[str, str]] | None]()
    semantic_hint_bindings = _Field[list[dict[str, Any]]]()
    metric_semantics = _Field[dict[str, str | dict[str, Any]] | None]()
    struct_parent_null_columns = _Field[list[str]]()
    analysis_settings = _Field[dict[str, Any] | None]()
    composite_keys = _Field[list[dict[str, Any]] | None]()
    groups = _Field[dict[str, Any] | None]()
    generator = _Field[dict[str, Any] | None]()
    row_fingerprint = _Field[str | None]()
    source_identity = _Field[dict[str, Any] | None]()
    csv_metadata = _Field[dict[str, Any] | None]()
    quality_score = _Field[float | None]()
    quality_exact_dimensions = _Field[list[str] | None]()
    quality_sampled_dimensions = _Field[list[str] | None]()
    quality_diagnostic_sampled_dimensions = _Field[list[str] | None]()
    quality_score_bounds = _Field[dict[str, Any] | None]()
    quality_columns_without_value_checks = _Field[list[dict[str, str]] | None]()
    quality_status = _Field[str]()
    quality_error = _Field[str | None]()

    @property
    def quality(self) -> DataQualityMetrics | None:
        quality = self._accessor.get("quality")
        return None if quality is None else DataQualityMetrics(quality)

    @property
    def column_profiles(self) -> list[ColumnProfile]:
        return [ColumnProfile(column) for column in self._accessor.get("column_profiles")]


ColumnProfile.__module__ = "dataprof"
DataQualityMetrics.__module__ = "dataprof"
QualityContribution.__module__ = "dataprof"
