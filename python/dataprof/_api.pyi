"""Type stubs for _api."""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from os import PathLike
from typing import Any, TypeVar

from ._arguments import _NullValuesInput, _ValueBoundsInput, _ValueCountsInput
from ._dataprof import (
    ProgressEvent,
    StopCondition,
)
from ._report import ProfileReport

_PartPath = TypeVar("_PartPath", bound=str | PathLike[str])

def profile(
    source: Any,
    *,
    engine: object = ...,
    chunk_size: object = ...,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    name: str | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    csv_skip_lines: int | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: object = ...,
    stop_condition: StopCondition | None = None,
    on_progress: Callable[[ProgressEvent], None] | None = None,
    progress_interval_ms: int | None = None,
    quality_dimensions: list[str] | None = None,
    metrics: list[str] | None = None,
    columns: list[str] | None = None,
    locale: str | None = None,
    positive_columns: list[str] | None = None,
    identifier_columns: list[str] | None = None,
    temporal_columns: list[str] | None = None,
    temporal_pairs: list[tuple[str, str]] | None = None,
    reference_date: date | str | None = None,
    duplicate_rows_exact_limit: int | None = None,
    unique_count_exact_limits: dict[str, int] | None = None,
    value_counts: _ValueCountsInput | None = None,
    value_bounds: _ValueBoundsInput | None = None,
    group_by: str | None = None,
    group_limit: int | None = None,
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    unchanged_ignore_columns: list[str] | None = None,
    threads: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a data source (file path, DataFrame, Arrow object, or iterable of Arrow objects)."""
    ...

class _UniqueCountLimits(dict[str, int]):
    optional: dict[str, int]
    def __init__(self, explicit: dict[str, int], optional: dict[str, int]) -> None: ...

def profile_file(
    path: str | PathLike[str] | list[_PartPath],
    *,
    engine: object = ...,
    chunk_size: object = ...,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    csv_skip_lines: int | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: object = ...,
    stop_condition: StopCondition | None = None,
    on_progress: Callable[[ProgressEvent], None] | None = None,
    progress_interval_ms: int | None = None,
    quality_dimensions: list[str] | None = None,
    metrics: list[str] | None = None,
    columns: list[str] | None = None,
    locale: str | None = None,
    positive_columns: list[str] | None = None,
    identifier_columns: list[str] | None = None,
    temporal_columns: list[str] | None = None,
    temporal_pairs: list[tuple[str, str]] | None = None,
    reference_date: date | str | None = None,
    duplicate_rows_exact_limit: int | None = None,
    unique_count_exact_limits: dict[str, int] | None = None,
    value_counts: _ValueCountsInput | None = None,
    value_bounds: _ValueBoundsInput | None = None,
    group_by: str | None = None,
    group_limit: int | None = None,
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    unchanged_ignore_columns: list[str] | None = None,
    threads: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a file path with file-oriented options."""
    ...
