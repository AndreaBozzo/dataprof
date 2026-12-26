"""Builder-style configuration over the profiling entry point."""

from __future__ import annotations as _annotations

from datetime import date as _date
from typing import Any as _Any, NoReturn as _NoReturn

from ._api import profile
from ._arguments import (
    _NullValuesInput,
    _removed_option_error,
    _ValueBoundsInput,
    _ValueCountsInput,
)
from ._dataprof import ProfilerConfig, StopCondition
from ._report import ProfileReport

# Stop-when shorthand strings removed in 0.16 with the incremental CSV engine,
# the only engine that evaluated them.
_REMOVED_STOP_SHORTHANDS = ("schema_stable", "schema_inference", "quality_sample")

# Valid metric pack names
_VALID_METRIC_PACKS = {"schema", "statistics", "patterns", "quality"}


class Profiler:
    """Builder-style profiler configuration.

    Chainable methods accumulate settings; call ``.profile(source)`` to run.

    Example::

        report = dp.Profiler().max_rows(5000).profile("data.csv")
        report = dp.Profiler().metrics(["quality"]).profile("data.csv")
    """

    def __init__(self) -> None:
        self._kwargs: dict[str, _Any] = {}

    def engine(self, engine: object) -> _NoReturn:
        """Removed in 0.16: raises ``ValueError``. The columnar engine reads every CSV file."""
        raise _removed_option_error("engine")

    def chunk_size(self, n: object) -> _NoReturn:
        """Removed in 0.16: raises ``ValueError``. Use :meth:`max_rows` for a prefix."""
        raise _removed_option_error("chunk_size")

    def memory_limit_mb(self, mb: int) -> Profiler:
        """Set memory limit in MB."""
        self._kwargs["memory_limit_mb"] = mb
        return self

    def format(self, fmt: str) -> Profiler:
        """Override format detection ("csv", "json", "jsonl", "parquet")."""
        self._kwargs["format"] = fmt
        return self

    def max_rows(self, n: int) -> Profiler:
        """Set maximum rows to analyze.

        Parquet selects up to 32 ranges spread across the source and records
        them in ``report.sampled_row_ranges``. Other inputs stop at the cap.
        """
        self._kwargs["max_rows"] = n
        return self

    def name(self, name: str) -> Profiler:
        """Set name for DataFrame sources in the report."""
        self._kwargs["name"] = name
        return self

    def source_version(self, version: str) -> Profiler:
        """Record the caller's version of the source; see :func:`dataprof.profile`."""
        self._kwargs["source_version"] = version
        return self

    def content_digest(self, enabled: bool = True) -> Profiler:
        """Enable or disable SHA-256 content digest computation for files and byte buffers."""
        self._kwargs["content_digest"] = enabled
        return self

    def csv_delimiter(self, d: str) -> Profiler:
        """Set single-character CSV delimiter."""
        self._kwargs["csv_delimiter"] = d
        return self

    def csv_flexible(self, flexible: bool) -> Profiler:
        """Allow variable-length CSV records."""
        self._kwargs["csv_flexible"] = flexible
        return self

    def csv_skip_lines(self, n: int) -> Profiler:
        """Skip this many lines before the CSV header."""
        self._kwargs["csv_skip_lines"] = n
        return self

    def encoding(self, encoding: str) -> Profiler:
        """Set the CSV text encoding ("utf-8", "latin-1" or "windows-1252")."""
        self._kwargs["encoding"] = encoding
        return self

    def sampling(self, strategy: object) -> _NoReturn:
        """Removed in 0.16: raises ``ValueError``. Use :meth:`max_rows` for a prefix."""
        raise _removed_option_error("sampling")

    def stop_condition(self, cond: StopCondition) -> Profiler:
        """Set early stop condition."""
        self._kwargs["stop_condition"] = cond
        return self

    def on_progress(self, cb: object) -> Profiler:
        """Set progress callback, called once per batch of CSV rows.

        Files that finish faster than ``progress_interval_ms`` may emit only
        start and finish events.
        """
        self._kwargs["on_progress"] = cb
        return self

    def progress_interval_ms(self, ms: int) -> Profiler:
        """Set minimum interval between progress events in ms."""
        self._kwargs["progress_interval_ms"] = ms
        return self

    def quality_dimensions(self, dims: list[str]) -> Profiler:
        """Select quality dimensions to evaluate."""
        self._kwargs["quality_dimensions"] = dims
        return self

    def columns(self, columns: list[str]) -> Profiler:
        """Select top-level columns to profile.

        Any explicit selection withholds row-level completeness and uniqueness.
        """
        self._kwargs["columns"] = columns
        return self

    def stop_when(self, condition: StopCondition | str) -> Profiler:
        """Set the stop condition from a :class:`StopCondition`.

        The shorthand strings "schema_stable", "schema_inference" and
        "quality_sample" were removed in 0.16 and raise ``ValueError``.
        """
        if isinstance(condition, str):
            if condition in _REMOVED_STOP_SHORTHANDS:
                raise ValueError(
                    f"stop_when({condition!r}) was removed in 0.16 with the incremental "
                    "CSV engine, the only engine that evaluated it. Use "
                    "StopCondition.max_rows(n) or StopCondition.max_bytes(n)."
                )
            raise ValueError(
                f"Unknown stop_when shorthand: {condition!r}. Pass a StopCondition, "
                "such as StopCondition.max_rows(n)."
            )
        self._kwargs["stop_condition"] = condition
        return self

    def locale(self, locale: str) -> Profiler:
        """Set locale for pattern detection (e.g. "IT", "US", "GB").

        Raises ValueError at profiling time if the tag names no supported
        locale; see :func:`profile` for the accepted spellings.
        """
        self._kwargs["locale"] = locale
        return self

    def positive_columns(self, columns: list[str]) -> Profiler:
        """Mark columns whose numeric values are expected to be non-negative."""
        self._kwargs["positive_columns"] = columns
        return self

    def identifier_columns(self, columns: list[str]) -> Profiler:
        """Mark columns to profile as semantic identifiers."""
        self._kwargs["identifier_columns"] = columns
        return self

    def temporal_columns(self, columns: list[str]) -> Profiler:
        """Mark columns whose values should contribute to timeliness metrics."""
        self._kwargs["temporal_columns"] = columns
        return self

    def temporal_pairs(self, pairs: list[tuple[str, str]]) -> Profiler:
        """Declare start/end column pairs for timeliness to compare as given."""
        self._kwargs["temporal_pairs"] = pairs
        return self

    def reference_date(self, date: _date | str) -> Profiler:
        """Fix the date timeliness measures against, so a score can be
        reproduced later on the same data.

        Takes a ``datetime.date`` or a ``"YYYY-MM-DD"`` string; see
        :func:`profile`.
        """
        self._kwargs["reference_date"] = date
        return self

    def threads(self, threads: int) -> Profiler:
        """Set the most threads one scan uses; see :func:`profile`."""
        self._kwargs["threads"] = threads
        return self

    def duplicate_rows_exact_limit(self, limit: int) -> Profiler:
        """Count duplicate rows exactly up to ``limit`` distinct rows, so
        ``max_duplicate_rows`` can decide on a source past one million rows.

        See :func:`profile` for the memory it costs.
        """
        self._kwargs["duplicate_rows_exact_limit"] = limit
        return self

    def unique_count_exact_limits(self, limits: dict[str, int]) -> Profiler:
        """Keep exact distinct counts for the named columns up to their limits."""
        self._kwargs["unique_count_exact_limits"] = dict(limits)
        return self

    def value_bounds(self, bounds: _ValueBoundsInput) -> Profiler:
        """Count values below each minimum and above each maximum."""
        self._kwargs["value_bounds"] = dict(bounds)
        return self

    def value_counts(self, columns: _ValueCountsInput) -> Profiler:
        """Collect bounded exact value counts for the named columns (default cap 64, max 1024)."""
        if isinstance(columns, dict):
            self._kwargs["value_counts"] = dict(columns)
        elif isinstance(columns, (list, tuple)):
            self._kwargs["value_counts"] = list(columns)
        else:
            self._kwargs["value_counts"] = columns
        return self

    def group_by(self, column: str) -> Profiler:
        """Profile one group per canonical value of ``column``."""
        self._kwargs["group_by"] = column
        return self

    def group_limit(self, limit: int) -> Profiler:
        """Set the maximum distinct groups retained when ``group_by`` is set (1 to 1,024)."""
        self._kwargs["group_limit"] = limit
        return self

    def null_values(self, values: _NullValuesInput | None) -> Profiler:
        """Snapshot the null vocabulary for subsequent profiles."""
        self._kwargs["null_values"] = ProfilerConfig(null_values=values).null_values
        return self

    def unique_keys(self, groups: list[list[str]]) -> Profiler:
        """Count repeats for the given groups of columns."""
        self._kwargs["unique_keys"] = groups
        return self

    def unique_keys_exact_limit(self, limit: int) -> Profiler:
        """Set the distinct limit for each requested key group."""
        self._kwargs["unique_keys_exact_limit"] = limit
        return self

    def unchanged_ignore_columns(self, columns: list[str]) -> Profiler:
        """Leave named columns out of the whole-row fingerprint used by ``max_unchanged_days``."""
        self._kwargs["unchanged_ignore_columns"] = (
            list(columns) if isinstance(columns, (list, tuple)) else columns
        )
        return self

    def metrics(self, packs: list[str]) -> Profiler:
        """Select metric packs to compute.

        Valid packs: "schema" (always included), "statistics", "patterns", "quality".
        Omitting a pack skips that category of computation entirely.
        """
        normalized_packs = [pack.lower() for pack in packs]
        unknown = set(normalized_packs) - _VALID_METRIC_PACKS
        if unknown:
            raise ValueError(
                f"Unknown metric packs: {sorted(unknown)}. "
                f"Valid packs: {sorted(_VALID_METRIC_PACKS)}"
            )
        self._kwargs["metrics"] = normalized_packs
        return self

    def profile(self, source: _Any) -> ProfileReport:
        """Profile the given source with accumulated settings.

        Accepts file paths (str/Path), pandas DataFrames, polars DataFrames,
        objects implementing the Arrow PyCapsule protocol, iterables of Arrow
        tables or batches, dict/list-of-dicts, or bytes with ``format=``.
        """
        return profile(source, **self._kwargs)

    def __repr__(self) -> str:
        settings = ", ".join(f"{k}={v!r}" for k, v in self._kwargs.items())
        return f"Profiler({settings})"


# Preserve the public import path for introspection and pickled API objects.
Profiler.__module__ = "dataprof"
