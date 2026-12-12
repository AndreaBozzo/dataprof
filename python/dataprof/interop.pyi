"""Type stubs for dataprof.interop — low-level Rust bindings.

These return the *Rust* ProfileReport (from ``_dataprof``), not the
high-level Python ``dataprof.ProfileReport`` wrapper.
"""

from os import PathLike

from ._arguments import _NullValuesInput
from ._columns import column_to_dict as column_to_dict
from ._dataprof import (  # type: ignore[import-not-found]
    ColumnProfile,
    DataQualityMetrics,
    ProfilerConfig,
    ProfileReport,
    RecordBatch,
)

def analyze_file(
    path: str | PathLike[str],
    config: ProfilerConfig | None = None,
    source_version: str | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport:
    """Analyze a file with optional config. Format auto-detected from extension."""
    ...

def profile_dataframe(
    df: object,
    name: str = "dataframe",
    max_rows: int | None = None,
    config: ProfilerConfig | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport:
    """Profile a pandas/polars DataFrame or Arrow C Array / C Stream producer."""
    ...

def profile_arrow(
    table: object,
    name: str = "arrow_table",
    max_rows: int | None = None,
    config: ProfilerConfig | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport:
    """Profile a PyArrow Table, RecordBatch, or one-shot Arrow C Stream producer."""
    ...

def analyze_csv_to_arrow(
    path: str | PathLike[str],
    *,
    null_values: _NullValuesInput | None = None,
) -> RecordBatch:
    """Analyze CSV and return column stats as Arrow RecordBatch."""
    ...

def analyze_parquet_to_arrow(
    path: str | PathLike[str],
    *,
    null_values: _NullValuesInput | None = None,
) -> RecordBatch:
    """Analyze Parquet and return column stats as Arrow RecordBatch."""
    ...

__all__ = [
    "analyze_file",
    "profile_dataframe",
    "profile_arrow",
    "analyze_csv_to_arrow",
    "analyze_parquet_to_arrow",
    "column_to_dict",
    "ProfilerConfig",
    "ProfileReport",
    "ColumnProfile",
    "DataQualityMetrics",
    "RecordBatch",
]
