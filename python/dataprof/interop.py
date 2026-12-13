"""Low-level interop functions for advanced usage.

These are direct bindings to the Rust profiling engine, without the
high-level dispatch and wrapping provided by ``dataprof.profile()``.
"""

from __future__ import annotations as _annotations

import os as _os

from dataprof._dataprof import (  # type: ignore[import-not-found]
    ColumnProfile,
    DataQualityMetrics,
    ProfilerConfig,
    ProfileReport,
    RecordBatch,
    analyze_csv_to_arrow as _analyze_csv_to_arrow,
    analyze_file as _analyze_file,
    analyze_parquet_to_arrow as _analyze_parquet_to_arrow,
    profile_arrow,
    profile_dataframe,
)

from ._arguments import _NullValuesInput
from ._columns import column_to_dict
from ._report import _check_source_version


def _normalize_pathlike(path: str | _os.PathLike[str], *, arg_name: str = "path") -> str:
    if isinstance(path, str):
        return path
    if isinstance(path, _os.PathLike):
        normalized = _os.fspath(path)
        if isinstance(normalized, str):
            return normalized
    raise TypeError(f"Expected str or path-like object for {arg_name}, got {type(path).__name__}")


def analyze_file(
    path: str | _os.PathLike[str],
    config: ProfilerConfig | None = None,
    source_version: str | None = None,
    *,
    null_values: _NullValuesInput | None = None,
) -> ProfileReport:
    _check_source_version(source_version)
    report = _analyze_file(_normalize_pathlike(path), config, null_values=null_values)
    if source_version is not None:
        report._record_source_version(source_version)
    return report


def analyze_csv_to_arrow(
    path: str | _os.PathLike[str],
    *,
    null_values: _NullValuesInput | None = None,
) -> RecordBatch:
    return _analyze_csv_to_arrow(_normalize_pathlike(path), null_values=null_values)


def analyze_parquet_to_arrow(
    path: str | _os.PathLike[str],
    *,
    null_values: _NullValuesInput | None = None,
) -> RecordBatch:
    return _analyze_parquet_to_arrow(_normalize_pathlike(path), null_values=null_values)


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
