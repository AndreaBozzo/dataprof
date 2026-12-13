"""Profiling dispatch and lightweight wrappers over the native extension."""

from __future__ import annotations as _annotations

import io as _io
import json as _json
import os as _os
import pathlib as _pathlib
import sys as _sys
import warnings as _warnings
from collections.abc import Callable as _Callable
from datetime import date as _date
from typing import Any as _Any

from ._arguments import _check_profile_options, _NullValuesInput
from ._dataprof import (
    ProfilerConfig,
    ProgressEvent,
    RowCountEstimate,
    SamplingStrategy,
    SchemaResult,
    StopCondition,
    StructureReport,
    analyze_file as _analyze_file,
    analyze_structure as _analyze_structure,
    infer_schema as _infer_schema,
    list_patterns as _list_patterns,
    profile_arrow as _profile_arrow,
    profile_columns as _profile_columns,
    profile_dataframe as _profile_dataframe,
    profile_parquet_bytes as _profile_parquet_bytes,
    quick_row_count as _quick_row_count,
)
from ._inputs import (
    _blank_outer_white_space,
    _bytes_buffer,
    _Column,
    _columns_from_csv_bytes,
    _columns_from_dict,
    _columns_from_records,
    _NonStandardJsonConstant,
    _scan_json_array_records,
    _scan_jsonl_records,
    _strict_json_loads,
)
from ._paths import _normalize_existing_file
from ._report import ProfileReport, _check_source_version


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


def infer_schema(path: str | _os.PathLike[str]) -> SchemaResult:
    """Infer a file schema from a string path or path-like object."""
    return _infer_schema(_normalize_existing_file(path))


def quick_row_count(path: str | _os.PathLike[str]) -> RowCountEstimate:
    """Estimate or count rows from a string path or path-like object."""
    return _quick_row_count(_normalize_existing_file(path))


def analyze_structure(
    path: str | _os.PathLike[str],
    max_rows: int | None = None,
) -> StructureReport:
    """Analyze file structure with a bounded, lightweight pass."""
    _check_profile_options({"max_rows": max_rows})
    return _analyze_structure(_normalize_existing_file(path), max_rows)


def list_patterns(locale: str | None = None) -> list[dict[str, _Any]]:
    """List supported pattern detectors.

    Args:
        locale: Optional locale. When provided, the result includes universal
            patterns plus the patterns specific to that locale. Supported:
            "CA", "DE", "FR", "GB", "IT", "US". Case, the ISO 3166-1 alpha-3
            spelling ("ITA") and the BCP 47 / POSIX forms ("it-IT", "it_IT")
            all normalise; an empty string means no locale.

    Returns:
        A list of dicts with ``name``, ``regex``, ``category``, ``locale``, and
        ``min_threshold`` keys, in detector order.

    Raises:
        ValueError: If ``locale`` names no supported locale.
    """
    return _list_patterns(locale)


def profile_file(
    path: str | _os.PathLike[str],
    *,
    engine: str = "auto",
    chunk_size: int | None = None,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: SamplingStrategy | None = None,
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
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a file path and return a report.

    This is the explicit file-oriented counterpart to :func:`profile`, with
    all file-only options kept in one place.

    Args:
        path: File path to profile.
        engine: File profiling engine ("auto", "incremental", "columnar").
            "streaming" aliases "incremental"; "arrow" aliases "columnar".
            Names are case-insensitive. CSV execution metadata reports the
            selected canonical engine ("incremental" or "columnar").
        chunk_size: Bytes to read per streaming chunk (None = adaptive).
            Bounds the working set and the granularity at which progress
            and stop conditions are evaluated; it never changes the
            result of a complete scan.
        memory_limit_mb: Memory limit in MB, applied by the incremental,
            columnar and async engines. Bounds retained per-column state;
            it does not drop rows.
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
        csv_flexible: Allow variable-length CSV records. Applies to file and
            async inputs, where True (default) recovers a row whose field count
            differs from the header and counts it in
            ``report.ragged_row_count``, and False raises ValueError on the
            first such row the profile reads: a row past ``max_rows`` is not
            judged. A source ending inside a quoted field is likewise
            profiled with ``report.unterminated_quote`` set, or refused under
            False. CSV bytes are always parsed strictly.
        jsonl_on_error: How to handle a JSON/JSONL record that cannot become a
            row — malformed JSON, or valid JSON that is not an object and so
            has no fields to profile: "skip" (default) skips it, counts it in
            ``report.execution.error_count``, and returns a partial profile;
            "strict" raises ValueError on the first such record. A file with no
            valid records always fails.
        sampling: Sampling strategy (e.g. SamplingStrategy.random(1000)).
        stop_condition: Early stop condition (e.g. StopCondition.max_rows(5000)).
            Cannot be used together with max_rows.
        on_progress: Callable receiving ProgressEvent objects during profiling.
            Only effective with engine="incremental". Files that finish faster
            than ``progress_interval_ms`` may emit only start and finish events.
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
        source_version: The version of the source being profiled, recorded
            verbatim as ``report.source_identity["version"]``: a table
            snapshot ID, a commit version, a load or batch ID. dataprof neither
            interprets nor verifies it; a pipeline compares it with the version
            it promotes. A non-empty string, or None to record nothing.
        content_digest: Whether to compute ``report.source_identity["content_sha256"]``
            (lowercase hex SHA-256 of the raw file bytes on disk). None uses
            the format default: enabled in-pass for CSV, JSON, and JSONL, and
            opt-in for Parquet (where True runs a whole-file streaming hash
            verified against file size and mtime).

    Returns:
        ProfileReport with analysis results and quality metrics.
    """
    if jsonl_on_error not in ("skip", "strict"):
        raise ValueError(f"jsonl_on_error must be 'skip' or 'strict', got {jsonl_on_error!r}.")
    _check_profile_options(
        {
            "max_rows": max_rows,
            "chunk_size": chunk_size,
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
            "unique_keys": unique_keys,
            "unique_keys_exact_limit": unique_keys_exact_limit,
        }
    )
    _check_source_version(source_version)
    config = ProfilerConfig(
        engine=engine,
        chunk_size=chunk_size,
        memory_limit_mb=memory_limit_mb,
        format=format,
        max_rows=max_rows,
        csv_delimiter=csv_delimiter,
        csv_flexible=csv_flexible,
        encoding=encoding,
        jsonl_on_error=jsonl_on_error,
        sampling=sampling,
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
        null_values=null_values,
        unique_keys=unique_keys,
        unique_keys_exact_limit=unique_keys_exact_limit,
        content_digest=content_digest,
    )
    normalized_path = _normalize_existing_file(path, arg_name="path")
    rust_report = _analyze_file(normalized_path, config)
    return ProfileReport(rust_report)._record_source_version(source_version)


def profile(
    source: _Any,
    *,
    engine: str = "auto",
    chunk_size: int | None = None,
    memory_limit_mb: int | None = None,
    format: str | None = None,
    max_rows: int | None = None,
    name: str | None = None,
    csv_delimiter: str | None = None,
    csv_flexible: bool | None = None,
    encoding: str | None = None,
    jsonl_on_error: str = "skip",
    sampling: SamplingStrategy | None = None,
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
    unique_keys: list[list[str]] | None = None,
    unique_keys_exact_limit: int | None = None,
    null_values: _NullValuesInput | None = None,
    source_version: str | None = None,
    content_digest: bool | None = None,
) -> ProfileReport:
    """Profile a data source and return a report.

    Accepts file paths (str/Path), pandas DataFrames, polars DataFrames,
    Arrow C Array / C Stream producers, dict/list-of-dicts, and bytes-like
    file contents when ``format=`` is provided. For pandas DataFrames, only
    ``df.columns`` are profiled; the index (unnamed, named, or ``MultiIndex``)
    is never included as a column. Call ``df.reset_index()`` first to profile
    index levels as data. Synchronous bytes use the
    in-memory columnar path and reject streaming-only controls such as
    ``chunk_size``, ``memory_limit_mb``, ``stop_condition``, and progress
    callbacks; use ``dataprof.asyncio.profile_bytes()`` for those.

    Args:
        source: Data source to profile.
        engine: File profiling engine ("auto", "incremental", "columnar").
            "streaming" aliases "incremental"; "arrow" aliases "columnar".
            Names are case-insensitive. CSV execution metadata reports the
            selected canonical engine ("incremental" or "columnar").
        chunk_size: Bytes to read per streaming chunk (None = adaptive).
            Bounds the working set and the granularity at which progress
            and stop conditions are evaluated; it never changes the
            result of a complete scan.
        memory_limit_mb: Memory limit in MB, applied by the incremental,
            columnar and async engines. Bounds retained per-column state;
            it does not drop rows.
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
        name: Name for DataFrame sources in the report.
        csv_delimiter: Single-character CSV delimiter (default: detected
            from the data).
        encoding: Explicit CSV encoding ("utf-8", "latin-1", or "windows-1252").
            "latin1" and "iso-8859-1" select Latin-1. "cp1252" selects Windows-1252.
            The default requires UTF-8. An explicit choice is recorded in
            the report's CSV metadata.
        csv_flexible: Allow variable-length CSV records. Applies to file and
            async inputs, where True (default) recovers a row whose field count
            differs from the header and counts it in
            ``report.ragged_row_count``, and False raises ValueError on the
            first such row the profile reads: a row past ``max_rows`` is not
            judged. A source ending inside a quoted field is likewise
            profiled with ``report.unterminated_quote`` set, or refused under
            False. CSV bytes are always parsed strictly.
        jsonl_on_error: How to handle a JSON/JSONL record that cannot become a
            row — malformed JSON, or valid JSON that is not an object and so has
            no fields to profile — applied identically to file, bytes, and async
            byte inputs: "skip" (default) skips it, counts it in
            ``report.execution.error_count``, and returns a partial profile;
            "strict" raises ValueError on the first such record. Input with no
            valid records always raises.
        sampling: Sampling strategy (e.g. SamplingStrategy.random(1000)).
        stop_condition: Early stop condition (e.g. StopCondition.max_rows(5000)).
            Cannot be used together with max_rows.
        on_progress: Callable receiving ProgressEvent objects during profiling.
            Only effective with engine="incremental". Files that finish faster
            than ``progress_interval_ms`` may emit only start and finish events.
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
        source_version: The version of the source being profiled, recorded
            verbatim as ``report.source_identity["version"]``: a table
            snapshot ID, a commit version, a load or batch ID. dataprof neither
            interprets nor verifies it; a pipeline compares it with the version
            it promotes. A non-empty string, or None to record nothing.
        content_digest: Whether to compute ``report.source_identity["content_sha256"]``
            (lowercase hex SHA-256 of the raw file bytes on disk). None uses
            the format default: enabled in-pass for CSV, JSON, and JSONL, and
            opt-in for Parquet (where True runs a whole-file streaming hash
            verified against file size and mtime).

    Returns:
        ProfileReport with analysis results and quality metrics.
    """
    if jsonl_on_error not in ("skip", "strict"):
        raise ValueError(f"jsonl_on_error must be 'skip' or 'strict', got {jsonl_on_error!r}.")
    _check_profile_options(
        {
            "max_rows": max_rows,
            "chunk_size": chunk_size,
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
            "unique_keys": unique_keys,
            "unique_keys_exact_limit": unique_keys_exact_limit,
        }
    )
    _check_source_version(source_version)

    # File path — build config and delegate to Rust
    if isinstance(source, (str, _pathlib.PurePath)):
        return profile_file(
            source,
            engine=engine,
            chunk_size=chunk_size,
            memory_limit_mb=memory_limit_mb,
            format=format,
            max_rows=max_rows,
            csv_delimiter=csv_delimiter,
            csv_flexible=csv_flexible,
            encoding=encoding,
            jsonl_on_error=jsonl_on_error,
            sampling=sampling,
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
            null_values=null_values,
            unique_keys=unique_keys,
            unique_keys_exact_limit=unique_keys_exact_limit,
            source_version=source_version,
            content_digest=content_digest,
        )

    # DataFrame/Arrow paths — build config for metric packs + quality dims + locale
    def _df_config(csv_encoding: str | None = None) -> ProfilerConfig | None:
        """Build a ProfilerConfig if any DataFrame-relevant options are set."""
        if any(
            v is not None
            for v in (
                max_rows,
                csv_encoding,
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
                null_values,
                unique_keys,
                unique_keys_exact_limit,
            )
        ):
            return ProfilerConfig(
                max_rows=max_rows,
                encoding=csv_encoding,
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
                null_values=null_values,
                unique_keys=unique_keys,
                unique_keys_exact_limit=unique_keys_exact_limit,
            )
        return None

    memory_config = _df_config()

    # Warn about file-only kwargs that are ignored for DataFrame/Arrow sources
    _file_only_kwargs = {
        "engine": engine != "auto",
        "chunk_size": chunk_size is not None,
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
        if sampling is not None and not getattr(sampling, "is_noop", False):
            raise ValueError(
                "sampling is not applied to in-memory sources. Use a file or async stream."
            )

    def _warn_if_config_ignored():
        _resolve_memory_controls()
        ignored = [k for k, v in _file_only_kwargs.items() if v]
        if ignored:
            _warnings.warn(
                f"Config kwargs {ignored} are ignored for DataFrame/Arrow sources. "
                "These options only apply to file paths.",
                stacklevel=3,
            )

    def _profile_python_dataframe(df: object, default_name: str) -> ProfileReport:
        rust_report = _profile_dataframe(df, name or default_name, max_rows, memory_config)
        return ProfileReport(rust_report)._record_source_version(source_version)

    def _profile_python_columns(
        columns: list[_Column],
        default_name: str,
        error_count: int = 0,
        row_count: int | None = None,
        source_type: str = "dataframe",
        source_format: str | None = None,
        source_bytes: int | None = None,
        csv_source: tuple[str, tuple[int, str | None, str | None] | None] | None = None,
        columns_declared: bool = True,
        csv_encoding: str | None = None,
    ) -> ProfileReport:
        rust_report = _profile_columns(
            columns,
            name or default_name,
            max_rows,
            _df_config(csv_encoding) if csv_encoding is not None else memory_config,
            error_count,
            row_count,
            source_type,
            source_format,
            source_bytes,
            csv_source,
            columns_declared,
        )
        return ProfileReport(rust_report)._record_source_version(source_version)

    if encoding is not None and not isinstance(source, (bytes, bytearray, memoryview, _io.BytesIO)):
        raise ValueError("encoding applies only to CSV file paths or CSV bytes.")

    if isinstance(source, dict):
        # A dict is a mapping of column name to cells, so an empty one is a
        # source with no columns and therefore no rows. That is a different
        # input from a record with no fields (`[{}]`), which is one row.
        _warn_if_config_ignored()
        return _profile_python_columns(_columns_from_dict(source), "dataframe")

    invalid_row_type = None
    if isinstance(source, list):
        invalid_row_type = next((type(row) for row in source if not isinstance(row, dict)), None)
        if invalid_row_type is None:
            _warn_if_config_ignored()
            record_columns, record_rows = _columns_from_records(source, max_rows)
            return _profile_python_columns(
                record_columns, "dataframe", row_count=record_rows, columns_declared=False
            )

    if isinstance(source, (bytes, bytearray, memoryview, _io.BytesIO)):
        if format is None:
            raise ValueError(
                "bytes and BytesIO sources require format='csv', 'json', 'jsonl', or 'parquet'. "
                "For async byte streams, use dataprof.asyncio.profile_bytes(data, format='csv')."
            )
        unsupported: list[str] = []
        if engine not in ("auto", "columnar"):
            unsupported.append("engine")
        if chunk_size is not None:
            unsupported.append("chunk_size")
        if memory_limit_mb is not None:
            unsupported.append("memory_limit_mb")
        if stop_condition is not None:
            unsupported.append("stop_condition")
        if on_progress is not None:
            unsupported.append("on_progress")
        if progress_interval_ms is not None:
            unsupported.append("progress_interval_ms")
        if csv_flexible is True:
            unsupported.append("csv_flexible=True")
        if unsupported:
            joined = ", ".join(unsupported)
            raise ValueError(
                f"Synchronous bytes input cannot apply: {joined}. "
                "Use max_rows for a row cap, or dataprof.asyncio.profile_bytes() "
                "for streaming controls."
            )
        if sampling is not None and not getattr(sampling, "is_noop", False):
            # Synchronous byte input is read by the pure-Python reader, which has
            # no row-by-row sampling stage. Returning a full profile while the
            # caller asked for a sample would misreport what was analyzed. An
            # explicit SamplingStrategy.none() asks for nothing, so it passes.
            raise ValueError(
                "sampling is not applied to synchronous bytes input. Write the data to a "
                "file, or use dataprof.asyncio.profile_bytes(data, format=..., "
                "sampling=...), which samples while streaming."
            )
        fmt = format.lower()
        if encoding is not None and fmt != "csv":
            raise ValueError("encoding applies only to CSV input.")
        buffer = _bytes_buffer(source)

        skipped = 0
        row_count: int | None = None
        csv_source = None
        if fmt == "csv":
            decoded_columns, csv_source = _columns_from_csv_bytes(
                buffer, csv_delimiter, max_rows, encoding
            )
        elif fmt == "jsonl":
            text = buffer.getvalue().decode("utf-8-sig")
            rows, skipped = _scan_jsonl_records(text, jsonl_on_error)
            decoded_columns, row_count = _columns_from_records(rows, max_rows)
        elif fmt == "json":
            text = buffer.getvalue().decode("utf-8-sig")
            try:
                rows = _strict_json_loads(_blank_outer_white_space(text))
            except _json.JSONDecodeError as exc:
                # Surface a dataprof error category, not a bare decoder exception.
                raise ValueError(
                    f"json bytes: malformed JSON (line {exc.lineno}, column {exc.colno})."
                ) from None
            except _NonStandardJsonConstant as exc:
                raise ValueError(f"json bytes: malformed JSON ({exc.description}).") from None
            if isinstance(rows, dict):
                # `all(...)` is vacuously true for `{}`, which would read an
                # empty object as a column-oriented document holding no rows.
                # The file scanner reads a root `{}` as one record instead, so
                # require at least one column before taking that branch.
                if rows and all(isinstance(values, (list, tuple)) for values in rows.values()):
                    decoded_columns = _columns_from_dict(rows)
                else:
                    decoded_columns, row_count = _columns_from_records([rows], max_rows)
            elif isinstance(rows, list):
                # An array is a document of records: elements that are not
                # objects follow the same policy the file and async scanners
                # apply, instead of rejecting the whole array.
                records, skipped = _scan_json_array_records(rows, jsonl_on_error)
                decoded_columns, row_count = _columns_from_records(records, max_rows)
            else:
                raise ValueError(
                    f"{fmt} bytes must decode to an object of columns or an array of "
                    f"row objects, got {type(rows).__name__}."
                )
        elif fmt == "parquet":
            # Read by the compiled Arrow/Parquet stack, the same one the file
            # path uses. Routing through pandas would put an optional
            # dependency behind an API documented as needing none, and would
            # change types and column order on the way through.
            return ProfileReport(
                _profile_parquet_bytes(
                    buffer.getvalue(),
                    name or "parquet_bytes",
                    max_rows,
                    memory_config,
                )
            )._record_source_version(source_version)
        else:
            raise ValueError("Unsupported bytes format. Use 'csv', 'json', 'jsonl', or 'parquet'.")

        # The buffer's own length, not the decoded cells: `size_bytes` on the
        # report is a statement about the input the caller handed over.
        return _profile_python_columns(
            decoded_columns,
            f"{fmt}_bytes",
            skipped,
            row_count,
            "bytes",
            fmt,
            len(buffer.getvalue()),
            csv_source,
            csv_encoding=encoding,
        )

    # DataFrame detection via module name. A polars or pandas object that is not
    # a DataFrame (e.g. polars LazyFrame.collect_batches()) falls through to the
    # Arrow protocol checks below when it exposes __arrow_c_stream__ and no
    # to_arrow().
    source_module = type(source).__module__ or ""
    is_arrow_c_stream_only = (
        hasattr(source, "__arrow_c_stream__")
        and not hasattr(source, "__arrow_c_array__")
        and not hasattr(source, "to_arrow")
    )

    is_pandas_module = source_module.startswith("pandas")
    if _is_pandas_dataframe(source, module_is_pandas=is_pandas_module) or (
        is_pandas_module and not is_arrow_c_stream_only
    ):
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
        unsupported = [k for k, v in _file_only_kwargs.items() if v and k != "engine"]
        if engine.lower() not in ("auto", "columnar", "arrow"):
            unsupported.append("engine")
        if jsonl_on_error != "skip":
            unsupported.append("jsonl_on_error")
        if unsupported:
            raise ValueError(
                f"Arrow streams cannot apply: {', '.join(unsupported)}. Use max_rows for a row cap."
            )
        _resolve_memory_controls()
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

    raise TypeError(
        f"Unsupported source type: {type(source).__module__}.{type(source).__name__}. "
        "Expected a file path (str/Path), pandas DataFrame, polars DataFrame, "
        "an object implementing the Arrow PyCapsule protocol, dict/list-of-dicts, "
        f"or bytes/BytesIO with format=.{hint}"
    )


# Preserve the public import path for introspection and pickled API objects.
infer_schema.__module__ = "dataprof"
quick_row_count.__module__ = "dataprof"
analyze_structure.__module__ = "dataprof"
list_patterns.__module__ = "dataprof"
profile_file.__module__ = "dataprof"
profile.__module__ = "dataprof"
