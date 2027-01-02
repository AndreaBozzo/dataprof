"""Profiling dispatch and lightweight wrappers over the native extension."""

from __future__ import annotations as _annotations

import io as _io
import os as _os
import pathlib as _pathlib
import sys as _sys
import warnings as _warnings
from collections.abc import Callable as _Callable, Iterable as _Iterable
from datetime import date as _date
from typing import Any as _Any, TypeVar as _TypeVar

from ._arguments import (
    _REMOVED,
    _check_profile_options,
    _check_removed_options,
    _NullValuesInput,
    _PolicyBounds,
    _ValueBoundsInput,
    _ValueCountsInput,
)
from ._dataprof import (
    ProfilerConfig,
    ProgressEvent,
    StopCondition,
    analyze_bytes as _analyze_bytes,
    analyze_file as _analyze_file,
    analyze_parquet_parts as _analyze_parquet_parts,
    profile_arrow as _profile_arrow,
    profile_arrow_iterable as _profile_arrow_iterable,
    profile_columns as _profile_columns,
    profile_dataframe as _profile_dataframe,
)
from ._inputs import (
    _Column,
    _columns_from_dict,
    _columns_from_records,
)
from ._paths import _normalize_existing_file
from ._report import ProfileReport, _check_source_version

# ``list`` is invariant, so a ``list[Path]`` needs the element type to vary.
_PartPath = _TypeVar("_PartPath", bound=str | _os.PathLike[str])


def _has_arrow_protocol(obj: object) -> bool:
    """Return True if ``obj`` exposes the Arrow PyCapsule stream or array interface."""
    return hasattr(obj, "__arrow_c_stream__") or hasattr(obj, "__arrow_c_array__")


def _is_pandas_dataframe(source: object, *, module_is_pandas: bool = False) -> bool:
    """Return True if ``source`` is a pandas DataFrame (including subclasses).

    Looks up ``pandas`` in ``sys.modules`` without importing it, falling back
    to the class name only when a stand-in carries a ``pandas`` module name
    without pandas loaded.
    """
    pandas = _sys.modules.get("pandas")
    if pandas is not None:
        df_type = getattr(pandas, "DataFrame", None)
        if isinstance(df_type, type):
            return isinstance(source, df_type)
    return module_is_pandas and type(source).__name__ == "DataFrame"


def _unwrap_narwhals_dataframe(source: object) -> object:
    """Unwrap an eager Narwhals DataFrame backed by pandas or polars.

    Other Narwhals backends (such as PyArrow) and Narwhals LazyFrames stay
    untouched so they keep their existing routes.
    """
    source_module = type(source).__module__ or ""
    if source_module.startswith("narwhals") and type(source).__name__ == "DataFrame":
        to_native = getattr(source, "to_native", None)
        if callable(to_native):
            native = to_native()
            native_module = type(native).__module__ or ""
            if _is_pandas_dataframe(
                native, module_is_pandas=native_module.startswith("pandas")
            ) or (native_module.startswith("polars") and hasattr(native, "to_arrow")):
                return native
    return source


def _is_arrow_iterable_item(item: object) -> bool:
    """Return True if ``item`` can start an Arrow/frame iterable passed as a list."""
    if _has_arrow_protocol(item):
        return True
    unwrapped = _unwrap_narwhals_dataframe(item)
    module = type(unwrapped).__module__ or ""
    return _is_pandas_dataframe(unwrapped, module_is_pandas=module.startswith("pandas"))


def _prepare_arrow_iterable(source: _Iterable[_Any]) -> _Iterable[_Any]:
    """Lazily unwrap Narwhals DataFrames inside an iterable.

    Pandas DataFrames (including unwrapped Narwhals-over-pandas frames) pass
    through to ``profile_arrow_iterable`` so Rust converts each frame like a
    single frame, preserving ``pandas/<dtype>`` native types and per-cell
    markers (#1645). References to each yielded item are cleared before pulling
    the next so peak memory stays bounded.
    """
    for item in source:
        unwrapped = _unwrap_narwhals_dataframe(item)
        del item
        yield unwrapped
        del unwrapped


class _UniqueCountLimits(dict[str, int]):
    """Explicit `unique_count_exact_limits`, plus optional ones for `dataprof.check`.

    An optional limit applies to the whole table when the column is profiled and is
    ignored when it is absent, where an explicit one is an error.
    """

    def __init__(self, explicit: dict[str, int], optional: dict[str, int]) -> None:
        super().__init__(explicit)
        self.optional = optional


def profile_file(
    path: str | _os.PathLike[str] | list[_PartPath],
    *,
    engine: object = _REMOVED,
    chunk_size: object = _REMOVED,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    csv_skip_lines: int | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: object = _REMOVED,
    stop_condition: StopCondition | None = None,
    on_progress: _Callable[[ProgressEvent], None] | None = None,
    progress_interval_ms: int | None = None,
    quality_dimensions: list[str] | None = None,
    metrics: list[str] | None = None,
    columns: list[str] | None = None,
    locale: str | None = None,
    positive_columns: list[str] | None = None,
    identifier_columns: list[str] | None = None,
    temporal_columns: list[str] | None = None,
    temporal_pairs: list[tuple[str, str]] | None = None,
    reference_date: _date | str | None = None,
    duplicate_rows_exact_limit: int | None = None,
    unique_count_exact_limits: dict[str, int] | None = None,
    value_counts: _ValueCountsInput | None = None,
    value_bounds: _ValueBoundsInput | None = None,
    group_by: str | None = None,
    group_limit: int | None = None,
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    row_ignore_columns: list[str] | None = None,
    threads: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a file path and return a report.

    This is the explicit file-oriented counterpart to :func:`profile`.

    Args:
        path: File, directory of Parquet parts, or list of Parquet paths.
        engine: Removed in 0.16: passing it raises ValueError. The columnar
            engine reads every CSV file and ``report.execution["engine"]``
            reads ``"columnar"``.
        chunk_size: Removed in 0.16: passing it raises ValueError. Use
            ``max_rows`` to profile a prefix.
        memory_limit_mb: Memory limit in MB, applied by the columnar engine.
            Bounds retained per-column state; it does not drop rows.
        format: Override format detection ("csv", "json", "jsonl", "parquet").
            "json" reads one standard JSON document — an array of objects, or
            one object as a single record — which may be pretty-printed across
            lines. "jsonl" reads one record per physical line: a record may not
            span lines, and a line may not hold more than one value. Byte
            sources have no extension to read the grammar from, so they require
            this argument.
        max_rows: Maximum rows to analyze. Parquet selects up to 32 ranges
            spread across the file; other formats stop at the row cap.
            Parquet records the selection in ``report.sampled_row_ranges``.
        csv_delimiter: Single-character CSV delimiter (default: detected
            from the data).
        encoding: Explicit CSV encoding ("utf-8", "latin-1", or "windows-1252").
            "latin1" and "iso-8859-1" select Latin-1. "cp1252" selects Windows-1252.
            The default requires UTF-8. An explicit choice is recorded in
            the report's CSV metadata.
        csv_skip_lines: Lines to skip before the CSV header, for an export that
            writes a title or a timestamp above it. Blank lines count. Recorded
            in ``report.csv_metadata``; input that is not CSV raises ValueError.
        csv_flexible: Allow variable-length CSV records. Applies to files and bytes,
            where True (default) recovers a row whose field count
            differs from the header and counts it in
            ``report.ragged_row_count``, and False raises ValueError on the
            first such row the profile reads: a row past ``max_rows`` is not
            judged. A source ending inside a quoted field is likewise
            profiled with ``report.unterminated_quote`` set, or refused under
            False.
        jsonl_on_error: How to handle a JSON/JSONL record that cannot become a
            row — malformed JSON, or valid JSON that is not an object and so
            has no fields to profile: "skip" (default) skips it, counts it in
            ``report.execution.error_count``, and returns a partial profile;
            "strict" raises ValueError on the first such record. A file with no
            valid records always fails.
        sampling: Removed in 0.16: passing it raises ValueError. Every strategy
            read the whole file; use ``max_rows`` to profile a prefix.
        stop_condition: Early stop condition (e.g. StopCondition.max_rows(5000)).
            Cannot be used together with max_rows.
        on_progress: Callable receiving ProgressEvent objects during profiling,
            once per batch of CSV rows. Files that finish faster than
            ``progress_interval_ms`` may emit only start and finish events.
        progress_interval_ms: Minimum interval between progress events in ms
            (default: 500).
        quality_dimensions: List of quality dimensions to evaluate.
            Valid values: "completeness", "consistency", "uniqueness",
            "accuracy", "timeliness", "validity", "precision". None = all
            dimensions (default). An empty list requests no dimension, which
            means quality is not analyzed at all: ``quality`` and
            ``quality_score`` are None, the same as omitting "quality" from
            ``metrics``.
        metrics: List of metric packs to compute. Valid values: "schema"
            (always included), "statistics", "patterns", "quality".
            None = all packs (default).
        columns: Top-level columns to profile. None selects every column;
            an empty list returns a report with no profiled columns. Reports
            preserve source order rather than the order supplied here. Any
            explicit selection withholds row-level completeness and uniqueness.
        locale: Locale for pattern detection. Supported: "CA", "DE", "FR",
            "GB", "IT", "US"; "it", "ITA" and "it-IT" all mean "IT", and an
            unsupported tag raises ValueError rather than silently suppressing
            every locale-specific pattern.
        positive_columns: Columns whose numeric values are expected to be
            non-negative.
        identifier_columns: Numeric-looking columns to treat as semantic
            identifiers instead of measures.
        temporal_columns: Columns whose values should contribute to timeliness
            quality metrics.
        temporal_pairs: ``(start, end)`` column pairs whose dates timeliness
            compares row by row, such as ``("valid_from", "valid_until")``.
            Declared pairs are compared as given; the remaining temporal
            columns are still paired by name.
        reference_date: The date timeliness measures against, as a
            ``datetime.date`` or a ``"YYYY-MM-DD"`` string. None reads today's
            UTC date when the run starts, so an unchanged source's timeliness
            score moves as the calendar does; a fixed date makes it
            reproducible. The report records which one it used under
            ``quality.timeliness["clock"]``.
        null_values: A sequence of markers to add, NullValues.replace(...) to
            replace them, or a dict of complete rules with "*" as fallback.
        unique_keys: Ordered groups of columns whose repeat counts and samples
            should be recorded. Rows with every key cell null are skipped.
        unique_keys_exact_limit: Distinct keys to retain per requested group,
            defaulting to one million. Counts become lower bounds past the limit.
        row_ignore_columns: Columns to leave out of whole-row measures
            (``duplicate_rows`` and the whole-row fingerprint behind
            ``max_unchanged_days``). Ignored columns stay in the report and in
            every single-column, key, and record-completeness measure.
        unique_count_exact_limits: Positive distinct-count limits per named
            column, for example ``{"order_id": 2_000_000}``. A named column keeps
            XXH3-128 fingerprints in memory outside ``memory_limit_mb``.
            Its count becomes approximate above the limit.
        duplicate_rows_exact_limit: Distinct rows counted exactly for
            duplicate rows before the count becomes an estimate. None keeps
            one million. An estimated count leaves ``max_duplicate_rows``
            unevaluated under either scope. Set the limit to at least the
            number of rows being profiled for an exact count. It costs 10 to 20
            bytes per distinct row, kept even past ``memory_limit_mb`` so the
            verdict does not depend on the machine. The report records it under
            ``quality.metrics.uniqueness["duplicate_rows_exact_limit"]``.
        threads: The most threads one scan uses, so a shared machine can keep
            cores for other work. None uses the processors available to the
            process, up to eight. 1 keeps the scan on the calling thread. Only
            CSV, Parquet and Arrow or DataFrame sources use more than one, and
            a CSV with a byte stop condition is read one batch at a time. The
            report is the same whatever the count, and does not record it.
        source_version: The version of the source being profiled, recorded
            verbatim as ``report.source_identity["version"]``: a table
            snapshot ID, a commit version, a load or batch ID. dataprof neither
            interprets nor verifies it; a pipeline compares it with the version
            it promotes. A non-empty string, or None to record nothing.
        content_digest: Whether to compute ``report.source_identity["content_sha256"]``
            (lowercase hex SHA-256 of the raw input bytes). None uses
            the format default: enabled in-pass for CSV, JSON, and JSONL, and
            opt-in for Parquet (where True runs a whole-file streaming hash
            verified against file size and mtime).

    Returns:
        ProfileReport with analysis results and quality metrics.
    """
    if jsonl_on_error not in ("skip", "strict"):
        raise ValueError(f"jsonl_on_error must be 'skip' or 'strict', got {jsonl_on_error!r}.")
    _check_removed_options(engine=engine, chunk_size=chunk_size, sampling=sampling)
    _check_profile_options(
        {
            "max_rows": max_rows,
            "memory_limit_mb": memory_limit_mb,
            "progress_interval_ms": progress_interval_ms,
            "quality_dimensions": quality_dimensions,
            "metrics": metrics,
            "columns": columns,
            "positive_columns": positive_columns,
            "identifier_columns": identifier_columns,
            "temporal_columns": temporal_columns,
            "temporal_pairs": temporal_pairs,
            "duplicate_rows_exact_limit": duplicate_rows_exact_limit,
            "unique_count_exact_limits": unique_count_exact_limits,
            "value_counts": value_counts,
            "value_bounds": value_bounds,
            "group_by": group_by,
            "group_limit": group_limit,
            "unique_keys": unique_keys,
            "unique_keys_exact_limit": unique_keys_exact_limit,
            "row_ignore_columns": row_ignore_columns,
            "threads": threads,
            "csv_skip_lines": csv_skip_lines,
        }
    )
    _check_source_version(source_version)
    config = ProfilerConfig(
        memory_limit_mb=memory_limit_mb,
        format=format,
        max_rows=max_rows,
        csv_delimiter=csv_delimiter,
        csv_flexible=csv_flexible,
        csv_skip_lines=csv_skip_lines,
        encoding=encoding,
        jsonl_on_error=jsonl_on_error,
        stop_condition=stop_condition,
        on_progress=on_progress,
        progress_interval_ms=progress_interval_ms,
        quality_dimensions=quality_dimensions,
        metrics=metrics,
        columns=columns,
        locale=locale,
        positive_columns=positive_columns,
        identifier_columns=identifier_columns,
        temporal_columns=temporal_columns,
        temporal_pairs=temporal_pairs,
        reference_date=reference_date,
        duplicate_rows_exact_limit=duplicate_rows_exact_limit,
        unique_count_exact_limits=unique_count_exact_limits,
        value_counts=value_counts,
        value_bounds=value_bounds,
        group_by=group_by,
        group_limit=group_limit,
        null_values=null_values,
        unique_keys=unique_keys,
        unique_keys_exact_limit=unique_keys_exact_limit,
        row_ignore_columns=row_ignore_columns,
        threads=threads,
        content_digest=content_digest,
        group_value_bounds=value_bounds.groups if isinstance(value_bounds, _PolicyBounds) else None,
    )
    if isinstance(unique_count_exact_limits, _UniqueCountLimits):
        config = config._with_optional_unique_count_exact_limits(unique_count_exact_limits.optional)
    if isinstance(path, list):
        rust_report = _analyze_parquet_parts([_normalize_existing_file(p) for p in path], config)
    else:
        rust_report = _analyze_file(_normalize_existing_file(path), config)
    return ProfileReport(rust_report)._record_source_version(source_version)


def profile(
    source: _Any,
    *,
    engine: object = _REMOVED,
    chunk_size: object = _REMOVED,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    name: str | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    csv_skip_lines: int | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: object = _REMOVED,
    stop_condition: StopCondition | None = None,
    on_progress: _Callable[[ProgressEvent], None] | None = None,
    progress_interval_ms: int | None = None,
    quality_dimensions: list[str] | None = None,
    metrics: list[str] | None = None,
    columns: list[str] | None = None,
    locale: str | None = None,
    positive_columns: list[str] | None = None,
    identifier_columns: list[str] | None = None,
    temporal_columns: list[str] | None = None,
    temporal_pairs: list[tuple[str, str]] | None = None,
    reference_date: _date | str | None = None,
    duplicate_rows_exact_limit: int | None = None,
    unique_count_exact_limits: dict[str, int] | None = None,
    value_counts: _ValueCountsInput | None = None,
    value_bounds: _ValueBoundsInput | None = None,
    group_by: str | None = None,
    group_limit: int | None = None,
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    row_ignore_columns: list[str] | None = None,
    threads: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a data source and return a report.

    Accepts file paths (str/Path), pandas DataFrames, polars DataFrames,
    Arrow C Array / C Stream producers, iterables of Arrow tables or batches,
    dict/list-of-dicts, and bytes-like file contents when ``format=`` is
    provided. For pandas DataFrames, only ``df.columns`` are profiled; the
    index (unnamed, named, or ``MultiIndex``) is never included as a column.
    Call ``df.reset_index()`` first to profile index levels as data. Bytes use
    the file engines and options. A JSON object of arrays in a byte buffer is
    read as columns.

    Args:
        source: Data source to profile. A directory or nonempty list of paths
            reads one Parquet dataset in lexical filename order.
        engine: Removed in 0.16: passing it raises ValueError. The columnar
            engine reads every CSV file and ``report.execution["engine"]``
            reads ``"columnar"``.
        chunk_size: Removed in 0.16: passing it raises ValueError. Use
            ``max_rows`` to profile a prefix.
        memory_limit_mb: Memory limit in MB, applied by the columnar engine.
            Bounds retained per-column state; it does not drop rows.
        format: Override format detection ("csv", "json", "jsonl", "parquet").
            "json" reads one standard JSON document — an array of objects, or
            one object as a single record — which may be pretty-printed across
            lines. "jsonl" reads one record per physical line: a record may not
            span lines, and a line may not hold more than one value. Byte
            sources have no extension to read the grammar from, so they require
            this argument.
        max_rows: Maximum rows to analyze. Parquet files and Parquet bytes
            select up to 32 ranges spread across the source and record the
            selection in ``report.sampled_row_ranges``; other inputs, CSV and
            JSON bytes included, stop at the row cap.
        name: Name for in-memory sources in the report.
        csv_delimiter: Single-character CSV delimiter (default: detected
            from the data).
        encoding: Explicit CSV encoding ("utf-8", "latin-1", or "windows-1252").
            "latin1" and "iso-8859-1" select Latin-1. "cp1252" selects Windows-1252.
            The default requires UTF-8. An explicit choice is recorded in
            the report's CSV metadata.
        csv_skip_lines: Lines to skip before the CSV header, for an export that
            writes a title or a timestamp above it. Blank lines count. Recorded
            in ``report.csv_metadata``; input that is not CSV raises ValueError.
        csv_flexible: Allow variable-length CSV records. Applies to files and bytes,
            where True (default) recovers a row whose field count
            differs from the header and counts it in
            ``report.ragged_row_count``, and False raises ValueError on the
            first such row the profile reads: a row past ``max_rows`` is not
            judged. A source ending inside a quoted field is likewise
            profiled with ``report.unterminated_quote`` set, or refused under
            False.
        jsonl_on_error: How to handle a JSON/JSONL record that cannot become a
            row — malformed JSON, or valid JSON that is not an object and so has
            no fields to profile — applied identically to file and byte
            inputs: "skip" (default) skips it, counts it in
            ``report.execution.error_count``, and returns a partial profile;
            "strict" raises ValueError on the first such record. Input with no
            valid records always raises.
        sampling: Removed in 0.16: passing it raises ValueError. Every strategy
            read the whole file; use ``max_rows`` to profile a prefix.
        stop_condition: Early stop condition (e.g. StopCondition.max_rows(5000)).
            Cannot be used together with max_rows.
        on_progress: Callable receiving ProgressEvent objects during profiling,
            once per batch of CSV rows. Files that finish faster than
            ``progress_interval_ms`` may emit only start and finish events.
        progress_interval_ms: Minimum interval between progress events in ms
            (default: 500).
        quality_dimensions: List of quality dimensions to evaluate.
            Valid values: "completeness", "consistency", "uniqueness",
            "accuracy", "timeliness", "validity", "precision". None = all
            dimensions (default). An empty list requests no dimension, which
            means quality is not analyzed at all: ``quality`` and
            ``quality_score`` are None, the same as omitting "quality" from
            ``metrics``.
        metrics: List of metric packs to compute. Valid values: "schema"
            (always included), "statistics", "patterns", "quality".
            None = all packs (default). Omitting a pack skips that
            category of computation entirely.
        columns: Top-level columns to profile. None selects every column;
            an empty list returns a report with no profiled columns. Reports
            preserve source order rather than the order supplied here. Any
            explicit selection withholds row-level completeness and uniqueness.
        locale: Locale for pattern detection. Boosts confidence for
            locale-matching patterns and suppresses non-matching locale
            patterns. None = no preference. Supported: "CA", "DE", "FR", "GB",
            "IT", "US"; "it", "ITA" and "it-IT" all mean "IT", and an
            unsupported tag raises ValueError rather than silently suppressing
            every locale-specific pattern.
        positive_columns: Columns whose numeric values are expected to be
            non-negative.
        identifier_columns: Numeric-looking columns to treat as semantic
            identifiers instead of measures.
        temporal_columns: Columns whose values should contribute to timeliness
            quality metrics.
        temporal_pairs: ``(start, end)`` column pairs whose dates timeliness
            compares row by row, such as ``("valid_from", "valid_until")``.
            Declared pairs are compared as given; the remaining temporal
            columns are still paired by name.
        reference_date: The date timeliness measures against, as a
            ``datetime.date`` or a ``"YYYY-MM-DD"`` string. None reads today's
            UTC date when the run starts, so an unchanged source's timeliness
            score moves as the calendar does; a fixed date makes it
            reproducible. The report records which one it used under
            ``quality.timeliness["clock"]``.
        null_values: A sequence of markers to add, NullValues.replace(...) to
            replace them, or a dict of complete rules with "*" as fallback.
        unique_keys: Ordered groups of columns whose repeat counts and samples
            should be recorded. Rows with every key cell null are skipped.
        unique_keys_exact_limit: Distinct keys to retain per requested group,
            defaulting to one million. Counts become lower bounds past the limit.
        row_ignore_columns: Columns to leave out of whole-row measures
            (``duplicate_rows`` and the whole-row fingerprint behind
            ``max_unchanged_days``). Ignored columns stay in the report and in
            every single-column, key, and record-completeness measure.
        unique_count_exact_limits: Positive distinct-count limits per named
            column, for example ``{"order_id": 2_000_000}``. A named column keeps
            XXH3-128 fingerprints in memory outside ``memory_limit_mb``.
            Its count becomes approximate above the limit.
        duplicate_rows_exact_limit: Distinct rows counted exactly for
            duplicate rows before the count becomes an estimate. None keeps
            one million. An estimated count leaves ``max_duplicate_rows``
            unevaluated under either scope. Set the limit to at least the
            number of rows being profiled for an exact count. It costs 10 to 20
            bytes per distinct row, kept even past ``memory_limit_mb`` so the
            verdict does not depend on the machine. The report records it under
            ``quality.metrics.uniqueness["duplicate_rows_exact_limit"]``.
        threads: The most threads one scan uses, so a shared machine can keep
            cores for other work. None uses the processors available to the
            process, up to eight. 1 keeps the scan on the calling thread. Only
            CSV, Parquet and Arrow or DataFrame sources use more than one, and
            a CSV with a byte stop condition is read one batch at a time. The
            report is the same whatever the count, and does not record it.
        source_version: The version of the source being profiled, recorded
            verbatim as ``report.source_identity["version"]``: a table
            snapshot ID, a commit version, a load or batch ID. dataprof neither
            interprets nor verifies it; a pipeline compares it with the version
            it promotes. A non-empty string, or None to record nothing.
        content_digest: Whether to compute ``report.source_identity["content_sha256"]``
            (lowercase hex SHA-256 of the raw input bytes). None uses
            the format default: enabled in-pass for CSV, JSON, and JSONL, and
            opt-in for Parquet (where True runs a whole-file streaming hash
            verified against file size and mtime).

    Returns:
        ProfileReport with analysis results and quality metrics.
    """
    if jsonl_on_error not in ("skip", "strict"):
        raise ValueError(f"jsonl_on_error must be 'skip' or 'strict', got {jsonl_on_error!r}.")
    _check_removed_options(engine=engine, chunk_size=chunk_size, sampling=sampling)
    _check_profile_options(
        {
            "max_rows": max_rows,
            "memory_limit_mb": memory_limit_mb,
            "progress_interval_ms": progress_interval_ms,
            "quality_dimensions": quality_dimensions,
            "metrics": metrics,
            "columns": columns,
            "positive_columns": positive_columns,
            "identifier_columns": identifier_columns,
            "temporal_columns": temporal_columns,
            "temporal_pairs": temporal_pairs,
            "duplicate_rows_exact_limit": duplicate_rows_exact_limit,
            "unique_count_exact_limits": unique_count_exact_limits,
            "value_counts": value_counts,
            "value_bounds": value_bounds,
            "group_by": group_by,
            "group_limit": group_limit,
            "unique_keys": unique_keys,
            "unique_keys_exact_limit": unique_keys_exact_limit,
            "row_ignore_columns": row_ignore_columns,
            "threads": threads,
            "csv_skip_lines": csv_skip_lines,
        }
    )
    _check_source_version(source_version)

    parts = (
        isinstance(source, list)
        and bool(source)
        and all(isinstance(p, (str, _os.PathLike)) for p in source)
    )
    if parts or isinstance(
        source, (str, _pathlib.PurePath, bytes, bytearray, memoryview, _io.BytesIO)
    ):
        config = ProfilerConfig(
            memory_limit_mb=memory_limit_mb,
            format=format,
            max_rows=max_rows,
            csv_delimiter=csv_delimiter,
            csv_flexible=csv_flexible,
            csv_skip_lines=csv_skip_lines,
            encoding=encoding,
            jsonl_on_error=jsonl_on_error,
            stop_condition=stop_condition,
            on_progress=on_progress,
            progress_interval_ms=progress_interval_ms,
            quality_dimensions=quality_dimensions,
            metrics=metrics,
            columns=columns,
            locale=locale,
            positive_columns=positive_columns,
            identifier_columns=identifier_columns,
            temporal_columns=temporal_columns,
            temporal_pairs=temporal_pairs,
            reference_date=reference_date,
            duplicate_rows_exact_limit=duplicate_rows_exact_limit,
            unique_count_exact_limits=unique_count_exact_limits,
            value_counts=value_counts,
            value_bounds=value_bounds,
            group_by=group_by,
            group_limit=group_limit,
            null_values=null_values,
            unique_keys=unique_keys,
            unique_keys_exact_limit=unique_keys_exact_limit,
            row_ignore_columns=row_ignore_columns,
            threads=threads,
            content_digest=content_digest,
        )
        if parts:
            rust_report = _analyze_parquet_parts(
                [_normalize_existing_file(p) for p in source], config
            )
        elif isinstance(source, (str, _pathlib.PurePath)):
            rust_report = _analyze_file(_normalize_existing_file(source, arg_name="path"), config)
        else:
            if format is None:
                raise ValueError(
                    "bytes and BytesIO sources require format='csv', 'json', 'jsonl', or 'parquet'."
                )
            data = source.getvalue() if isinstance(source, _io.BytesIO) else bytes(source)
            rust_report = _analyze_bytes(data, name or f"{format.lower()}_bytes", config)
        return ProfileReport(rust_report)._record_source_version(source_version)

    # DataFrame/Arrow paths — build config for metric packs + quality dims + locale
    def _df_config() -> ProfilerConfig | None:
        """Build a ProfilerConfig if any DataFrame-relevant options are set."""
        if any(
            v is not None
            for v in (
                max_rows,
                quality_dimensions,
                metrics,
                columns,
                locale,
                positive_columns,
                identifier_columns,
                temporal_columns,
                temporal_pairs,
                reference_date,
                duplicate_rows_exact_limit,
                unique_count_exact_limits,
                value_counts,
                value_bounds,
                group_by,
                group_limit,
                null_values,
                unique_keys,
                unique_keys_exact_limit,
                row_ignore_columns,
                threads,
            )
        ):
            return ProfilerConfig(
                max_rows=max_rows,
                quality_dimensions=quality_dimensions,
                metrics=metrics,
                columns=columns,
                locale=locale,
                positive_columns=positive_columns,
                identifier_columns=identifier_columns,
                temporal_columns=temporal_columns,
                temporal_pairs=temporal_pairs,
                reference_date=reference_date,
                duplicate_rows_exact_limit=duplicate_rows_exact_limit,
                unique_count_exact_limits=unique_count_exact_limits,
                value_counts=value_counts,
                value_bounds=value_bounds,
                group_by=group_by,
                group_limit=group_limit,
                null_values=null_values,
                unique_keys=unique_keys,
                unique_keys_exact_limit=unique_keys_exact_limit,
                row_ignore_columns=row_ignore_columns,
                threads=threads,
            )
        return None

    memory_config = _df_config()

    # Warn about file-only kwargs that are ignored for DataFrame/Arrow sources
    _file_only_kwargs = {
        "memory_limit_mb": memory_limit_mb is not None,
        "format": format is not None,
        "csv_delimiter": csv_delimiter is not None,
        "csv_flexible": csv_flexible is not None,
        "on_progress": on_progress is not None,
        "progress_interval_ms": progress_interval_ms is not None,
        "content_digest": content_digest is not None,
    }

    def _resolve_memory_controls():
        nonlocal max_rows
        if stop_condition is not None:
            if max_rows is not None:
                raise ValueError("Cannot use both max_rows and stop_condition.")
            max_rows = stop_condition._memory_row_limit()

    def _check_stream_controls():
        unsupported = [k for k, v in _file_only_kwargs.items() if v]
        if jsonl_on_error != "skip":
            unsupported.append("jsonl_on_error")
        if unsupported:
            raise ValueError(
                f"Arrow streams cannot apply: {', '.join(unsupported)}. Use max_rows for a row cap."
            )
        _resolve_memory_controls()

    def _warn_if_config_ignored():
        _resolve_memory_controls()
        ignored = [k for k, v in _file_only_kwargs.items() if v]
        if ignored:
            _warnings.warn(
                f"Config kwargs {ignored} are ignored for DataFrame/Arrow sources. "
                "These options only apply to file paths and bytes.",
                stacklevel=3,
            )

    def _profile_python_dataframe(df: object, default_name: str) -> ProfileReport:
        rust_report = _profile_dataframe(df, name or default_name, max_rows, memory_config)
        return ProfileReport(rust_report)._record_source_version(source_version)

    def _profile_python_columns(
        columns: list[_Column],
        default_name: str,
        row_count: int | None = None,
        columns_declared: bool = True,
    ) -> ProfileReport:
        rust_report = _profile_columns(
            columns,
            name or default_name,
            max_rows,
            memory_config,
            row_count,
            columns_declared,
        )
        return ProfileReport(rust_report)._record_source_version(source_version)

    if encoding is not None:
        raise ValueError("encoding applies only to CSV file paths or CSV bytes.")
    if csv_skip_lines is not None:
        raise ValueError("csv_skip_lines applies only to CSV file paths or CSV bytes.")

    if isinstance(source, dict):
        # A dict is a mapping of column name to cells, so an empty one is a
        # source with no columns and therefore no rows. That is a different
        # input from a record with no fields (`[{}]`), which is one row.
        _warn_if_config_ignored()
        return _profile_python_columns(_columns_from_dict(source), "dataframe")

    invalid_row_type = None
    if isinstance(source, list):
        if source and not isinstance(source[0], dict) and _is_arrow_iterable_item(source[0]):
            _check_stream_controls()
            return ProfileReport(
                _profile_arrow_iterable(
                    _prepare_arrow_iterable(source), name or "arrow_stream", max_rows, memory_config
                )
            )._record_source_version(source_version)
        invalid_row_type = next((type(row) for row in source if not isinstance(row, dict)), None)
        if invalid_row_type is None:
            _warn_if_config_ignored()
            record_columns, record_rows = _columns_from_records(source, max_rows)
            return _profile_python_columns(
                record_columns, "dataframe", row_count=record_rows, columns_declared=False
            )

    source = _unwrap_narwhals_dataframe(source)

    # DataFrame detection via module name. A polars or pandas object that is not
    # a DataFrame (e.g. polars LazyFrame.collect_batches(), pandas TextFileReader)
    # falls through to the Arrow protocol or iterable checks below.
    source_module = type(source).__module__ or ""
    is_arrow_c_stream_only = (
        hasattr(source, "__arrow_c_stream__")
        and not hasattr(source, "__arrow_c_array__")
        and not hasattr(source, "to_arrow")
    )

    is_pandas_module = source_module.startswith("pandas")
    if _is_pandas_dataframe(source, module_is_pandas=is_pandas_module):
        _warn_if_config_ignored()
        return _profile_python_dataframe(source, "dataframe")

    if source_module.startswith("polars") and not is_arrow_c_stream_only:
        _warn_if_config_ignored()
        return _profile_python_dataframe(source, "dataframe")

    # One-shot streams must reject ignored controls before exporting a capsule.
    # Existing Table, DataFrame and C Array adapters retain their behavior.
    if hasattr(source, "__arrow_c_stream__") and not (
        hasattr(source, "__arrow_c_array__")
        or (source_module.startswith("pyarrow") and type(source).__name__ == "Table")
    ):
        _check_stream_controls()
        return ProfileReport(
            _profile_arrow(source, name or "arrow_stream", max_rows, memory_config)
        )._record_source_version(source_version)

    # PyArrow objects (Table, RecordBatch) or any Arrow PyCapsule-compatible object
    if source_module.startswith("pyarrow") or hasattr(source, "__arrow_c_array__"):
        _warn_if_config_ignored()
        rust_report = _profile_arrow(source, name or "arrow_data", max_rows, memory_config)
        return ProfileReport(rust_report)._record_source_version(source_version)

    if invalid_row_type is not None:
        raise TypeError(
            "A list source must contain one dict per row. "
            f"Found {invalid_row_type.__module__}.{invalid_row_type.__qualname__}. "
            "Pass the engine's Arrow output from toArrow(), .arrow(), or fetch_record_batch()."
        )

    if (
        isinstance(source, _Iterable)
        and not isinstance(source, _os.PathLike)
        and not hasattr(source, "scanner")
        and not (source_module.startswith("narwhals") and type(source).__name__ == "LazyFrame")
    ):
        _check_stream_controls()
        return ProfileReport(
            _profile_arrow_iterable(
                _prepare_arrow_iterable(source), name or "arrow_stream", max_rows, memory_config
            )
        )._record_source_version(source_version)

    # A dataset that only exports through a scanner (lance.dataset(), for
    # one) is lazy like a pyarrow Dataset: name the call that reads it, and
    # .to_table() only when the source has it.
    hint = ""
    if hasattr(source, "scanner"):
        hint = " It is a lazy dataset: pass .scanner().to_reader() to stream it"
        hint += ", or .to_table()." if hasattr(source, "to_table") else "."
    if source_module.startswith("narwhals") and type(source).__name__ == "LazyFrame":
        hint = (
            " It is a Narwhals lazy frame: pass .collect() to materialize it, "
            "or .to_native() to access the underlying native object, "
            "such as a DuckDB relation that dataprof can stream."
        )
    # Query results that export Arrow through a method rather than the
    # PyCapsule protocol, such as a dlt relation (iter_arrow, arrow).
    arrow_methods = [
        method
        for method in ("iter_arrow", "arrow", "to_arrow")
        if callable(getattr(type(source), method, None))
    ]
    if not hint and arrow_methods:
        exports = " or ".join(f".{method}()" for method in arrow_methods)
        hint = f" It exports Arrow: pass its {exports} result."

    raise TypeError(
        f"Unsupported source type: {type(source).__module__}.{type(source).__name__}. "
        "Expected a file path (str/Path), pandas DataFrame, polars DataFrame, "
        "an object implementing the Arrow PyCapsule protocol, dict/list-of-dicts, "
        f"or bytes/BytesIO with format=.{hint}"
    )


# Preserve the public import path for introspection and pickled API objects.
profile_file.__module__ = "dataprof"
profile.__module__ = "dataprof"
