"""Type stubs for the compiled Rust extension module `dataprof._dataprof`.

This declares the raw symbols exported by the PyO3 extension. The public
`dataprof` package (`__init__.pyi`) re-exports the data types from here and
wraps the module-level functions with Python-friendly APIs.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import date
from typing import Any, NoReturn

from ._arguments import _NullValuesInput

__version__: str
_compiled_capabilities: dict[str, bool]
_build_commit: str | None
_build_dirty: bool | None

# --- Configuration ---

class NullValues:
    @classmethod
    def add(cls, tokens: Sequence[str]) -> NullValues: ...
    @classmethod
    def replace(cls, tokens: Sequence[str]) -> NullValues: ...
    @classmethod
    def typed_only(cls) -> NullValues: ...

class ProfilerConfig:
    """Profiler configuration with Python-friendly kwargs."""

    def __init__(
        self,
        engine: str = "auto",
        chunk_size: int | None = None,
        memory_limit_mb: int | None = None,
        format: str | None = None,
        max_rows: int | None = None,
        csv_delimiter: str | None = None,
        csv_flexible: bool | None = None,
        jsonl_on_error: str | None = None,
        sampling: SamplingStrategy | None = None,
        stop_condition: StopCondition | None = None,
        on_progress: Callable[[ProgressEvent], None] | None = None,
        progress_interval_ms: int | None = None,
        quality_dimensions: list[str] | None = None,
        metrics: list[str] | None = None,
        locale: str | None = None,
        positive_columns: list[str] | None = None,
        identifier_columns: list[str] | None = None,
        temporal_columns: list[str] | None = None,
        columns: list[str] | None = None,
        temporal_pairs: list[tuple[str, str]] | None = None,
        reference_date: date | str | None = None,
        duplicate_rows_exact_limit: int | None = None,
        unique_count_exact_limits: dict[str, int] | None = None,
        unique_keys: list[list[str]] | None = None,
        unique_keys_exact_limit: int | None = None,
        content_digest: bool | None = None,
        encoding: str | None = None,
        *,
        null_values: _NullValuesInput | None = None,
    ) -> None: ...
    @property
    def null_values(self) -> NullValues | None: ...
    @property
    def engine(self) -> str: ...
    @property
    def chunk_size(self) -> int | None: ...
    @property
    def memory_limit_mb(self) -> int | None: ...
    @property
    def format(self) -> str | None: ...
    @property
    def max_rows(self) -> int | None: ...
    @property
    def locale(self) -> str | None: ...
    @property
    def columns(self) -> list[str] | None: ...
    @property
    def positive_columns(self) -> list[str]: ...
    @property
    def identifier_columns(self) -> list[str]: ...
    @property
    def temporal_columns(self) -> list[str]: ...
    @property
    def temporal_pairs(self) -> list[tuple[str, str]]: ...
    @property
    def reference_date(self) -> date | None: ...
    @property
    def duplicate_rows_exact_limit(self) -> int | None: ...
    @property
    def unique_count_exact_limits(self) -> dict[str, int]: ...
    @property
    def unique_keys(self) -> list[list[str]]: ...
    @property
    def unique_keys_exact_limit(self) -> int | None: ...
    @property
    def jsonl_on_error(self) -> str: ...
    @property
    def content_digest(self) -> bool | None: ...

# --- Sampling ---

class SamplingStrategy:
    """Sampling strategy for controlling how data is sampled during profiling."""

    @staticmethod
    def none() -> SamplingStrategy: ...
    @staticmethod
    def random(size: int) -> SamplingStrategy: ...
    @staticmethod
    def reservoir(size: int) -> SamplingStrategy: ...
    @staticmethod
    def systematic(interval: int) -> SamplingStrategy: ...
    @property
    def is_noop(self) -> bool: ...

# --- Stop Conditions ---

class StopCondition:
    """Composable stop condition for early termination."""

    def _memory_row_limit(self) -> int | None: ...
    @staticmethod
    def max_rows(n: int) -> StopCondition: ...
    @staticmethod
    def max_bytes(n: int) -> StopCondition: ...
    @staticmethod
    def schema_stable(consecutive_stable_rows: int) -> StopCondition: ...
    @staticmethod
    def confidence_threshold(threshold: float) -> StopCondition: ...
    @staticmethod
    def memory_pressure(threshold: float) -> StopCondition: ...
    @staticmethod
    def never() -> StopCondition: ...
    @staticmethod
    def schema_inference() -> StopCondition: ...
    @staticmethod
    def quality_sample() -> StopCondition: ...
    def __or__(self, other: StopCondition) -> StopCondition: ...
    def __and__(self, other: StopCondition) -> StopCondition: ...

# --- Progress ---

class ProgressEvent:
    """A progress event emitted during profiling."""

    kind: str
    rows_processed: int | None
    bytes_consumed: int | None
    elapsed_ms: int | None
    processing_speed: float | None
    percentage: float | None
    column_names: list[str] | None
    total_rows: int | None
    total_bytes: int | None
    truncated: bool | None
    message: str | None
    estimated_total_rows: int | None
    estimated_total_bytes: int | None

# --- Data types ---

class Pattern:
    """Detected pattern statistics, counting only semantically validated matches."""

    name: str
    regex: str
    match_count: int
    match_percentage: float
    category: str
    confidence: float

class ColumnProfile:
    """Column-level profiling statistics.

    Native float attributes retain full precision and may differ across engines
    with accumulation order. Cross-engine equality applies to the rounded
    metrics in ProfileReport.to_dict()/to_json(), for the same logical data,
    analysis options and analyzed population -- a sampled or truncated run is a
    different population, not a numeric difference. Loaded reports retain that
    serialized precision.
    """

    name: str
    data_type: str
    total_count: int
    null_count: int
    #: Canonical, order-independent fingerprint of the complete column.
    fingerprint: str | None
    unique_count: int | None
    unique_count_is_approximate: bool | None
    invalid_count: int | None
    #: Non-null values per lexical class -- ``numeric``, ``date``, ``boolean``,
    #: ``text`` -- over every value read (``metric_semantics["value_facts"]``;
    #: a report written before 0.15 counted the engine's reservoir sample).
    #: Answers what ``data_type`` cannot: whether a ``string`` column is
    #: ordinary text or one that defeated type inference. All four keys are
    #: always present; all-zero means "classified, nothing to classify"
    #: (all-null or zero rows), while ``None`` means the classification did
    #: not run.
    type_homogeneity: dict[str, int] | None
    #: Of the ``text`` values in ``type_homogeneity``, how many are numbers
    #: written with a decimal comma or digit-group separators (``10,50``,
    #: ``1.234,56``, ``1,234.56``). They are in no numeric statistic. ``None``
    #: means the count did not run, including a report written before dataprof
    #: recorded it; ``0`` means none were found.
    locale_number_count: int | None
    #: Of the ``numeric`` values in ``type_homogeneity``, how many keep a leading
    #: zero (``007``, ``08001``). At least 1% of them types the column as digit
    #: codes, so ``string``; fewer leave it numeric, read as the numbers they
    #: spell. ``None`` means the count did not run, including a report written
    #: before dataprof recorded it; ``0`` means none were found.
    zero_padded_count: int | None
    #: How many non-null values ``patterns`` were detected over: every value on
    #: the in-memory routes, at most the retained sample on the file, Arrow and
    #: streaming routes. Short of ``total_count - null_count``, the patterns
    #: describe a sample. ``None`` means detection did not run, or the report
    #: predates the count.
    pattern_values_checked: int | None
    #: The type the source declared, as ``{"system": ..., "name": ...}``:
    #: ``{"system": "arrow", "name": "decimal128(12, 2)"}``. Provenance, not a
    #: measurement. ``None`` means the source declares no type (CSV, JSON,
    #: JSONL, Python objects, SQLite), or the report predates the field.
    native_type: dict[str, str] | None
    null_percentage: float | None
    #: Distinct-value ratio over non-null values
    #: (``unique_count / (total_count - null_count)``), or ``None`` when
    #: distinct values were not counted or the column has no non-null values.
    uniqueness_ratio: float | None
    min: float | None
    max: float | None
    mean: float | None
    std_dev: float | None
    variance: float | None
    median: float | None
    mode: float | None
    skewness: float | None
    kurtosis: float | None
    coefficient_of_variation: float | None
    quartiles: dict[str, float | None] | None
    is_approximate: bool | None
    outlier_count: int | None
    exact: dict[str, str] | None
    #: Shortest value in Unicode scalar values, not UTF-8 bytes and not
    #: grapheme clusters. ASCII text is unaffected by that distinction; a
    #: combining sequence counts each scalar.
    min_length: int | None
    #: Longest value, in Unicode scalar values. See ``min_length``.
    max_length: int | None
    #: Mean length, in Unicode scalar values. See ``min_length``.
    avg_length: float | None
    true_count: int | None
    false_count: int | None
    true_ratio: float | None
    min_datetime: str | None
    max_datetime: str | None
    duration_days: float | None
    year_distribution: dict[str, int] | None
    month_distribution: dict[str, int] | None
    day_of_week_distribution: dict[str, int] | None
    hour_distribution: dict[str, int] | None
    slash_date_order: str | None
    largest_gap: dict[str, Any] | None
    #: Detected patterns, or ``None`` when no pattern evidence is available for
    #: this column -- detection did not run (no "patterns" metric pack), or the
    #: payload it was rebuilt from omitted the key. ``[]`` means detection ran
    #: and matched nothing. Redaction gates must treat ``None`` as unknown
    #: rather than safe; ``[]`` is a positive all-clear.
    patterns: list[Pattern] | None

class DataQualityMetrics:
    """Quality metrics informed by ISO 8000/25012 concepts."""

    @staticmethod
    def _attribute_error(name: str) -> NoReturn: ...

    low_sample_warning: bool
    score_weights: dict[str, float]

    @property
    def completeness(self) -> dict[str, Any] | None: ...
    @property
    def consistency(self) -> dict[str, Any] | None: ...
    @property
    def uniqueness(self) -> dict[str, Any] | None: ...
    @property
    def accuracy(self) -> dict[str, Any] | None: ...
    @property
    def timeliness(self) -> dict[str, Any] | None: ...
    @property
    def validity(self) -> dict[str, Any] | None: ...
    @property
    def precision(self) -> dict[str, Any] | None: ...
    def overall_quality_score(self) -> float | None: ...
    def assessed_dimensions(self) -> list[str]: ...
    def dimension_scores(self) -> dict[str, float | None]: ...

# --- Partial analysis results ---

class SchemaResult:
    """Result of fast schema inference."""

    @property
    def columns(self) -> list[dict[str, str]]: ...
    @property
    def rows_sampled(self) -> int: ...
    @property
    def inference_time_ms(self) -> int: ...
    @property
    def schema_stable(self) -> bool: ...
    @property
    def num_columns(self) -> int: ...
    @property
    def column_names(self) -> list[str]: ...

class RowCountEstimate:
    """Result of a quick row count."""

    @property
    def count(self) -> int: ...
    @property
    def exact(self) -> bool: ...
    @property
    def method(self) -> str: ...
    @property
    def count_time_ms(self) -> int: ...
    @property
    def relative_error(self) -> float | None: ...

class StructureColumnSummary:
    """Structural summary for one column."""

    @property
    def name(self) -> str: ...
    @property
    def data_type(self) -> str: ...
    @property
    def total_count(self) -> int | None: ...
    @property
    def null_count(self) -> int | None: ...
    @property
    def null_ratio(self) -> float | None: ...
    @property
    def unique_count(self) -> int | None: ...
    @property
    def uniqueness_ratio(self) -> float | None:
        """Distinct-value ratio over non-null values, or ``None`` when unavailable."""
        ...
    @property
    def distinct_count_approximate(self) -> bool | None: ...
    @property
    def provenance(self) -> str: ...

class StructureReport:
    """Lightweight structural summary for a file."""

    @property
    def source(self) -> str: ...
    @property
    def format(self) -> str: ...
    @property
    def row_count(self) -> RowCountEstimate: ...
    @property
    def rows_sampled(self) -> int: ...
    @property
    def source_exhausted(self) -> bool: ...
    @property
    def truncated(self) -> bool: ...
    @property
    def truncation_reason(self) -> str | None: ...
    @property
    def delimiter(self) -> str | None: ...
    @property
    def columns(self) -> list[StructureColumnSummary]: ...
    @property
    def warnings(self) -> list[str]: ...

# --- Arrow interop ---

class RecordBatch:
    """Arrow RecordBatch with PyCapsule interface for zero-copy exchange."""

    @property
    def num_rows(self) -> int: ...
    @property
    def num_columns(self) -> int: ...
    @property
    def column_names(self) -> list[str]: ...
    def to_pandas(self) -> Any: ...
    def to_polars(self) -> Any: ...
    def __arrow_c_schema__(self) -> object: ...
    def __arrow_c_array__(
        self, requested_schema: object | None = None
    ) -> tuple[object, object]: ...

# --- Raw report ---

class ProfileReport:
    """Raw Rust profiling report (wrapped by the public `dataprof.ProfileReport`)."""

    @property
    def id(self) -> str: ...
    @property
    def timestamp(self) -> str: ...
    @property
    def source(self) -> str: ...
    @property
    def source_type(self) -> str: ...
    @property
    def source_format(self) -> str | None: ...
    @property
    def columns_declared(self) -> bool | None: ...
    @property
    def modified_at(self) -> str | None: ...
    @property
    def source_library(self) -> str | None: ...
    @property
    def memory_bytes(self) -> int | None: ...
    @property
    def engine(self) -> str | None: ...
    @property
    def rows_processed(self) -> int: ...
    @property
    def columns_detected(self) -> int: ...
    @property
    def scan_time_ms(self) -> int: ...
    @property
    def source_exhausted(self) -> bool: ...
    @property
    def truncation_reason(self) -> str | None: ...
    @property
    def bytes_consumed(self) -> int | None: ...
    @property
    def throughput_rows_sec(self) -> float | None: ...
    @property
    def memory_peak_mb(self) -> float | None: ...
    @property
    def error_count(self) -> int: ...
    @property
    def ragged_row_count(self) -> int | None: ...
    @property
    def unterminated_quote(self) -> bool | None: ...
    @property
    def schema_version(self) -> int: ...
    @property
    def sampling_applied(self) -> bool: ...
    @property
    def sampling_ratio(self) -> float | None: ...
    @property
    def sampled_row_ranges(self) -> list[list[int]] | None: ...
    @property
    def recovery_events(self) -> list[dict[str, str]] | None: ...
    @property
    def column_profiles(self) -> list[ColumnProfile]: ...
    @property
    def quality(self) -> DataQualityMetrics | None: ...
    @property
    def quality_score(self) -> float | None: ...
    @property
    def quality_status(self) -> str: ...
    @property
    def quality_error(self) -> str | None: ...
    @property
    def quality_sampled_dimensions(self) -> list[str] | None: ...
    @property
    def quality_diagnostic_sampled_dimensions(self) -> list[str] | None: ...
    @property
    def quality_exact_dimensions(self) -> list[str] | None: ...
    @property
    def quality_score_bounds(self) -> dict[str, Any] | None: ...
    @property
    def quality_columns_without_value_checks(self) -> list[dict[str, str]] | None: ...
    @property
    def semantic_hint_bindings(self) -> list[dict[str, Any]]: ...
    @property
    def metric_semantics(self) -> dict[str, str | dict[str, Any]] | None: ...
    @property
    def struct_parent_null_columns(self) -> list[str]: ...
    @property
    def analysis_settings(self) -> dict[str, Any] | None: ...
    @property
    def composite_keys(self) -> list[dict[str, Any]] | None: ...
    @property
    def generator(self) -> dict[str, Any] | None: ...
    @property
    def source_identity(self) -> dict[str, Any] | None: ...
    @property
    def csv_metadata(self) -> dict[str, Any] | None: ...
    def _record_source_version(self, version: str) -> None: ...
    @staticmethod
    def from_json(text: str) -> ProfileReport: ...
    def quality_gate_json(
        self,
        *,
        min_rows: int | None = ...,
        min_quality_score: float | None = ...,
        min_dimension_scores: list[tuple[str, float]] = ...,
        max_null_percentage: list[tuple[str, float]] = ...,
        max_null_percentage_any: float | None = ...,
        max_null_count: list[tuple[str, int]] = ...,
        max_null_count_any: int | None = ...,
        max_invalid_percentage: list[tuple[str, float]] = ...,
        max_invalid_count: list[tuple[str, int]] = ...,
        max_duplicate_rows: int | None = ...,
        unique_columns: list[str] = ...,
        unique_keys: list[list[str]] = ...,
        max_date_age: list[tuple[str, int]] = ...,
        max_date_gap: list[tuple[str, int]] = ...,
        min_value: list[tuple[str, float]] = ...,
        max_value: list[tuple[str, float]] = ...,
        column_types: list[tuple[str, str]] = ...,
        require_quality: bool = ...,
        require_dimensions: list[str] = ...,
        scope: str = ...,
        baseline: ProfileReport | str | None = ...,
        allow_missing_baseline: bool = ...,
        max_quality_score_drop: float | None = ...,
        max_dimension_score_drops: list[tuple[str, float]] = ...,
        max_null_percentage_increase: list[tuple[str, float]] = ...,
        max_null_percentage_increase_any: float | None = ...,
        max_null_count_increase: list[tuple[str, int]] = ...,
        max_null_count_increase_any: int | None = ...,
        forbid_value_changes: list[str] = ...,
        forbid_date_regression: list[str] = ...,
        max_date_lag_increase: list[tuple[str, int]] = ...,
        max_distinct_drop: list[tuple[str, float]] = ...,
        max_distinct_drop_any: float | None = ...,
        max_row_count_drop: float | None = ...,
        max_row_count_growth: float | None = ...,
        require_columns: list[str] = ...,
        forbid_removed_columns: bool = ...,
        forbid_added_columns: bool = ...,
        forbid_findings: list[str] = ...,
        timeliness_clock: str = ...,
    ) -> str: ...
    def for_promotion(self, baseline: ProfileReport | str) -> ProfileReport: ...
    def findings_json(self, null_heavy_percentage: float, mixed_types_percentage: float) -> str: ...
    def summary_json(self) -> str: ...
    def to_json(self) -> str: ...

# --- Module-level functions ---

def analyze_file(
    path: str, config: ProfilerConfig | None = None, *, null_values: _NullValuesInput | None = None
) -> ProfileReport: ...
def list_patterns(locale: str | None = None) -> list[dict[str, Any]]: ...
def _decode_csv_text(data: bytes, encoding: str) -> str: ...
def _detect_csv_delimiter(data: bytes) -> tuple[str, int, str | None, str | None]: ...
def _jsonl_line_error(line: str, line_number: int) -> str | None: ...
def report_delta_json(a: ProfileReport | str, b: ProfileReport | str) -> str: ...
def findings_from_input_json(
    input: str, null_heavy_percentage: float, mixed_types_percentage: float
) -> str: ...
def decode_null_tokens_json(text: str) -> str: ...
def summary_unlisted_components(quality: str) -> list[str]: ...
def finding_codes() -> list[str]: ...
def profile_dataframe(
    df: Any,
    name: str = "dataframe",
    max_rows: int | None = None,
    config: ProfilerConfig | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport: ...
def profile_arrow(
    table: Any,
    name: str = "arrow_table",
    max_rows: int | None = None,
    config: ProfilerConfig | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport: ...
def profile_columns(
    columns: list[tuple[str, list[str | None], list[int], list[int]]],
    name: str,
    max_rows: int | None,
    config: ProfilerConfig | None,
    error_count: int = 0,
    row_count: int | None = None,
    source_type: str = "dataframe",
    source_format: str | None = None,
    source_bytes: int | None = None,
    csv_source: tuple[str, tuple[int, str | None, str | None] | None] | None = None,
    columns_declared: bool = True,
) -> ProfileReport: ...
def profile_parquet_bytes(
    data: bytes,
    name: str,
    max_rows: int | None,
    config: ProfilerConfig | None,
) -> ProfileReport: ...
def infer_schema(path: str) -> SchemaResult: ...
def quick_row_count(path: str) -> RowCountEstimate: ...
def analyze_structure(path: str, max_rows: int | None = None) -> StructureReport: ...
def analyze_csv_to_arrow(
    path: str, *, null_values: _NullValuesInput | None = None
) -> RecordBatch: ...
def analyze_parquet_to_arrow(
    path: str, *, null_values: _NullValuesInput | None = None
) -> RecordBatch: ...

# Async functions (available only with the `python-async` feature build)
async def profile_file_async(path: str, config: ProfilerConfig | None) -> ProfileReport: ...
async def profile_bytes_async(
    data: bytes, format: str, config: ProfilerConfig | None
) -> ProfileReport: ...
async def profile_url_async(
    url: str, format: str | None, config: ProfilerConfig | None
) -> ProfileReport: ...
async def infer_schema_stream_async(data: bytes, format: str) -> SchemaResult: ...
async def quick_row_count_stream_async(data: bytes, format: str) -> RowCountEstimate: ...

# Database functions (available only with the `database` feature build)
async def analyze_database_async(
    connection_string: str,
    query: str,
    batch_size: int = 10000,
    calculate_quality: bool | None = None,
    config: ProfilerConfig | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport: ...
async def count_table_rows_async(connection_string: str, table_name: str) -> int: ...
async def get_table_schema_async(connection_string: str, table_name: str) -> list[str]: ...
async def test_connection_async(connection_string: str) -> bool: ...
