"""Public report access, rendering, comparison, and persistence."""

from __future__ import annotations as _annotations

import copy as _copy
import csv as _csv
import functools as _functools
import html as _html
import json as _json
import os as _os
import tempfile as _tempfile
import warnings as _warnings
from collections.abc import (
    Callable as _Callable,
    Iterator as _Iterator,
    Mapping as _Mapping,
    Sequence as _Sequence,
)
from typing import Any as _Any, cast as _cast

from ._accessors import (
    ColumnProfile,
    DataQualityMetrics,
    QualityContribution,
    _NativeAccessor,
    _ReportView,
)
from ._columns import _column_record, _dominant_pattern, column_to_dict
from ._dataprof import (
    FlatSummary as _FlatSummary,
    ProfileReport as _RustProfileReport,
    policy_file_keywords as _policy_file_keywords,
    report_delta_json as _report_delta_json,
)
from ._findings import FindingsResult as _FindingsResult, _evaluate as _evaluate_findings
from ._gate import (
    QualityGateResult as _QualityGateResult,
    _Policy,
    _PolicyFieldError,
    _UniqueColumns,
)
from ._paths import _normalize_pathlike
from ._render import (
    _bounded,
    _column_flags,
    _estimate_tokens,
    _fit_section,
    _groups_summary,
    _may_expose_values,
    _one_line,
    _pattern_cell,
    _pct_str,
    _section_min_cost,
    _stats_cell,
    _value_counts_summary,
)
from ._report_backing import _view_from_flat_summary
from ._report_schema import _QUALITY_DIMENSIONS, REPORT_SCHEMA_VERSION
from ._rounding import _r2, _r4, _round_dimension, _round_quartiles, _rstat


def _format_contribution_explanation(entry: QualityContribution) -> str:
    """Format one failing contribution for :meth:`ProfileReport.explain`."""
    failing = entry.failing
    checked = entry.checked
    rule = entry.rule
    component = entry.component

    if component == "null_cells":
        body = f"{failing} of {checked} null cells"
    elif component == "incomplete_rows":
        body = f"{failing} of {checked} incomplete rows"
    elif component == "type_mismatch":
        body = f"{failing} of {checked} values outside column type"
    elif component == "mixed_date_formats":
        order = rule.get("dominant_slash_order")
        if isinstance(order, str):
            label = {"day_first": "day-first", "month_first": "month-first"}.get(order, order)
            body = f"{failing} of {checked} dates in a minority format (majority {label} order)"
        else:
            body = f"{failing} of {checked} dates in a minority format"
    elif component == "mixed_decimal_separators":
        body = f"{failing} of {checked} values with mixed decimal separators"
    elif component == "encoding_artifacts":
        body = f"{failing} of {checked} values with encoding artifacts"
    elif component == "duplicate_rows":
        body = f"{failing} of {checked} duplicate rows"
    elif component == "key_duplicates":
        body = f"{failing} of {checked} repeated key values"
    elif component == "outliers":
        lower = rule.get("lower_fence")
        upper = rule.get("upper_fence")
        if lower is not None and upper is not None:
            body = f"{failing} of {checked} outliers outside [{lower}, {upper}]"
        else:
            body = f"{failing} of {checked} outliers"
    elif component == "range_rule":
        label = rule.get("rule")
        if not isinstance(label, str):
            rules = rule.get("rules")
            label = ", ".join(rules) if isinstance(rules, list) and rules else None
        if label:
            body = f"{failing} of {checked} values outside {label} range"
        else:
            body = f"{failing} of {checked} range violations"
    elif component == "sign_rule":
        body = f"{failing} of {checked} negative values"
    elif component == "stale_dates":
        years = rule.get("max_data_age_years")
        if isinstance(years, int | float) and not isinstance(years, bool):
            label = str(int(years)) if float(years).is_integer() else str(years)
            unit = "year" if float(years) == 1.0 else "years"
            body = f"{failing} of {checked} dates older than {label} {unit}"
        else:
            body = f"{failing} of {checked} stale dates"
    elif component == "future_dates":
        ref = rule.get("reference_date")
        if isinstance(ref, str):
            body = f"{failing} of {checked} dates after {ref}"
        else:
            body = f"{failing} of {checked} future dates"
    elif component == "invalid_dates":
        body = f"{failing} of {checked} unparseable dates"
    elif component == "ordering":
        start = rule.get("start")
        end = rule.get("end")
        if isinstance(start, str) and isinstance(end, str):
            body = (
                f"{_one_line(start)} -> {_one_line(end)}, {failing} of {checked} pairs out of order"
            )
        else:
            body = f"{failing} of {checked} pairs out of order"
    elif component == "pattern_mismatch":
        pattern = rule.get("pattern")
        if isinstance(pattern, str):
            body = f"{failing} of {checked} values not matching {_one_line(pattern)}"
        else:
            body = f"{failing} of {checked} pattern mismatches"
    elif component == "decimal_scale":
        scale = rule.get("dominant_scale")
        if isinstance(scale, int) and not isinstance(scale, bool):
            body = f"{failing} of {checked} values off dominant scale ({scale} decimals)"
        else:
            body = f"{failing} of {checked} values off dominant scale"
    else:
        body = f"{failing} of {checked} failing {_one_line(component)}"

    if entry.column is not None:
        text = f"{_one_line(entry.column)}, {body}"
    else:
        text = body

    notes: list[str] = []
    if not entry.scored:
        notes.append("unscored")
    if isinstance(entry.coverage, dict) and "sampled" in entry.coverage:
        sampled = entry.coverage["sampled"]
        sample_size = sampled.get("sample_size") if isinstance(sampled, dict) else None
        population = sampled.get("population") if isinstance(sampled, dict) else None
        if (
            isinstance(sample_size, int)
            and not isinstance(sample_size, bool)
            and isinstance(population, int)
            and not isinstance(population, bool)
        ):
            notes.append(f"sampled: {sample_size} of {population}")
        elif isinstance(sample_size, int) and not isinstance(sample_size, bool):
            notes.append(f"sampled: {sample_size}")
        else:
            notes.append("sampled")
    if notes:
        text = f"{text} ({', '.join(notes)})"
    return text


def _quality_status_document(state: str, error: str | None) -> dict[str, _Any]:
    """Serialize the quality-computation outcome.

    One object, one fact, the same shape the Rust dialect writes. ``error`` is
    present only on ``failed``, where it is the whole point of the record.
    """
    document: dict[str, _Any] = {"state": state}
    if error is not None:
        document["error"] = error
    return document


def _atomic_write(path: str, writer: _Callable[[str], None]) -> None:
    path = _os.path.realpath(path)
    directory = _os.path.dirname(_os.path.abspath(path))
    basename = _os.path.basename(path)

    fd, temp_path = _tempfile.mkstemp(
        dir=directory,
        prefix=f".{basename}.",
        suffix=".tmp",
    )
    _os.close(fd)

    try:
        writer(temp_path)

        try:
            mode = _os.stat(path).st_mode & 0o777
        except FileNotFoundError:
            mode_path = f"{temp_path}.mode"
            mode_fd = _os.open(
                mode_path,
                _os.O_WRONLY | _os.O_CREAT | _os.O_EXCL,
                0o666,
            )
            try:
                mode = _os.fstat(mode_fd).st_mode & 0o777
            finally:
                _os.close(mode_fd)
                _os.unlink(mode_path)

        _os.chmod(temp_path, mode)
        _os.replace(temp_path, path)
    finally:
        try:
            _os.unlink(temp_path)
        except FileNotFoundError:
            pass


def _atomic_write_text(
    path: str,
    content: str,
    newline: str | None = None,
) -> None:
    def write(temp_path: str) -> None:
        with open(temp_path, "w", encoding="utf-8", newline=newline) as f:
            f.write(content)

    _atomic_write(path, write)


def _check_source_version(source_version: object) -> None:
    """Refuse a ``source_version=`` that cannot identify anything, before any scan."""
    if source_version is None:
        return
    if not isinstance(source_version, str):
        raise TypeError(
            f"source_version must be a string or None, got {type(source_version).__name__}."
        )
    if not source_version.strip():
        raise ValueError(
            "source_version must not be empty: an empty version identifies no data. "
            "Pass None to record no version."
        )


_CHECK_POLICY_DEFAULTS: dict[str, _Any] = {
    "min_rows": None,
    "min_quality_score": None,
    "min_dimension_scores": None,
    "max_null_percentage": None,
    "max_null_count": None,
    "max_invalid_percentage": None,
    "max_invalid_count": None,
    "max_duplicate_rows": None,
    "unique_columns": None,
    "max_date_age": None,
    "max_date_gap": None,
    "min_value": None,
    "max_value": None,
    "column_types": None,
    "allowed_values": None,
    "require_metrics": None,
    "scope": "full_source",
    "allow_missing_baseline": False,
    "max_quality_score_drop": None,
    "max_dimension_score_drops": None,
    "max_null_percentage_increase": None,
    "max_null_count_increase": None,
    "forbid_value_changes": None,
    "forbid_new_values": None,
    "forbid_date_format_changes": None,
    "forbid_date_regression": None,
    "max_date_lag_increase": None,
    "max_unchanged_days": None,
    "max_distinct_drop": None,
    "max_mean_change": None,
    "max_row_count_drop": None,
    "max_row_count_growth": None,
    "require_columns": None,
    "exact_columns": None,
    "forbid_removed_columns": False,
    "forbid_added_columns": False,
    "forbid_findings": None,
    "groups": None,
    "timeliness_clock": "fixed",
}


class _Unset:
    """Default of a ``check()`` keyword that has a non-None default.

    Tells "not passed" apart from "passed with the default value", so an
    explicit ``scope="full_source"`` still overrides a policy file (#1635).
    """

    def __init__(self, default: object) -> None:
        self.default = default

    def __repr__(self) -> str:
        return repr(self.default)


_SCOPE_UNSET: _Any = _Unset("full_source")
_ALLOW_MISSING_BASELINE_UNSET: _Any = _Unset(False)
_FORBID_REMOVED_COLUMNS_UNSET: _Any = _Unset(False)
_FORBID_ADDED_COLUMNS_UNSET: _Any = _Unset(False)
_TIMELINESS_CLOCK_UNSET: _Any = _Unset("fixed")


def _load_policy_file(policy_path: str) -> dict[str, _Any]:
    """Read a JSON policy file through the Rust strict loader."""
    try:
        with open(policy_path, "rb") as handle:
            raw_bytes = handle.read()
    except OSError as exc:
        detail = exc.strerror or str(exc)
        raise ValueError(f"cannot read policy file {policy_path}: {detail}") from exc
    # A file name need not be valid Unicode, and here it is only shown.
    shown = policy_path.encode("utf-8", "backslashreplace").decode()
    return _policy_file_keywords(raw_bytes, shown)


def _non_string_key_path(
    value: object, path: str = "policy", active: frozenset[int] = frozenset()
) -> str | None:
    """The path of the first mapping key that is not a string, which JSON cannot hold.

    A container that holds itself, which no file can spell, is refused with its
    path; a value shared by two keys is not a cycle and stays valid.
    """
    if isinstance(value, (_Mapping, list, tuple)):
        if id(value) in active:
            raise TypeError(
                f"policy mapping must hold JSON values, as a policy file does: {path} "
                "contains itself"
            )
        active = active | {id(value)}
    if isinstance(value, _Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                return f"{path}[{key!r}]"
            found = _non_string_key_path(item, f"{path}[{key!r}]", active)
            if found is not None:
                return found
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            found = _non_string_key_path(item, f"{path}[{index}]", active)
            if found is not None:
                return found
    return None


def _load_policy_mapping(policy: _Mapping[str, _Any]) -> dict[str, _Any]:
    """Read a policy given as a mapping through the same strict loader as a file."""
    # json.dumps would turn a key such as 1 or True into "1" or "true", a
    # column name a policy file could only spell as text.
    bad_key = _non_string_key_path(policy)
    if bad_key is not None:
        raise TypeError(
            f"policy mapping keys must be strings, as in a policy file: {bad_key} is not"
        )

    def nested_mapping(value: object) -> dict[str, _Any]:
        # A nested mapping (MappingProxyType, a UserDict) reads as an object,
        # as it does at the top level; its keys were checked above.
        if isinstance(value, _Mapping):
            return dict(value)
        raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")

    try:
        raw_bytes = _json.dumps(dict(policy), allow_nan=False, default=nested_mapping).encode(
            "utf-8"
        )
    except (TypeError, ValueError) as exc:
        raise TypeError(
            f"policy mapping must hold JSON values, as a policy file does: {exc}"
        ) from None
    return _policy_file_keywords(raw_bytes, "<policy mapping>")


def _error_from_override(key: str, overridden: set[str]) -> bool:
    """Return True when a field error came from a caller override rather than the policy file."""
    if key == "value_bounds":
        return "min_value" in overridden or "max_value" in overridden
    return key in overridden


class ProfileReport:
    """Report access and export methods shared by native and restored backings.

    Supports dict-like column access::

        report["column_name"]          # -> ColumnProfile
        "column_name" in report        # -> bool
        for name in report: ...        # iterate column names
        len(report)                    # number of columns

    Cross-engine numeric equality applies to the rounded metrics exported by
    ``to_dict()`` and ``to_json()``, for the same logical data, analysis options
    and analyzed population -- a sampled or truncated run is a different
    population, not a numeric difference. Native column float attributes retain
    full precision and may differ in their final digits with accumulation order.
    Loading a report preserves its serialized precision.
    """

    _MAX_REPR_COLUMNS = 15
    #: Columns the value-checks note names before it counts the rest.
    _MAX_NOTE_COLUMNS = 5

    def __init__(
        self,
        report: _RustProfileReport | _ReportView,
    ):
        self._native_report = None if isinstance(report, _ReportView) else report
        self._flat_summary = report.flat_summary if isinstance(report, _ReportView) else None
        self._report = (
            report if isinstance(report, _ReportView) else _ReportView(_NativeAccessor(report))
        )

    # -- Property accessors --

    @property
    def id(self) -> str | None:
        """Report identifier, or None for a flat ``to_dict()`` summary.

        Flat summaries do not record an identifier, including current ones.
        """
        return self._report.id

    @property
    def timestamp(self) -> str | None:
        """Creation timestamp, or None for a flat ``to_dict()`` summary.

        Flat summaries do not record a timestamp, including current ones.
        """
        return self._report.timestamp

    @property
    def source(self) -> str:
        return self._report.source

    @property
    def source_type(self) -> str:
        return self._report.source_type

    @property
    def source_format(self) -> str | None:
        """The format a file, bytes or stream source was parsed as.

        ``"csv"``, ``"json"``, ``"jsonl"``, ``"parquet"``, or ``"arrow"`` for
        an Arrow C stream. ``None`` for a query or dataframe source, for a
        stream that recorded none, and for a summary written before 0.14.
        """
        return self._report.source_format

    @property
    def columns_declared(self) -> bool | None:
        """Whether a dataframe source listed its columns before its rows.

        ``False`` for a list of records, whose columns are the keys of the
        records read. ``None`` for another kind of source, and for a report
        written before 0.15.
        """
        return self._report.columns_declared

    @property
    def modified_at(self) -> str | None:
        """Last modification timestamp of a file source (RFC 3339 UTC, second precision).

        Reads ``data_source.modified_at`` from the canonical document. ``None``
        for non-file sources, when the filesystem provides no mtime, and for a
        flat ``to_dict()`` summary, which carries no ``data_source``.
        """
        return self._report.modified_at

    @property
    def engine(self) -> str | None:
        return self._report.engine

    @property
    def recovery_events(self) -> list[dict[str, str]] | None:
        """Failed attempts and retries in order; None means history is unknown.

        An empty list means no recovery occurred. Each event records ``kind``,
        ``attempted``, ``retry`` and diagnostic ``error`` text.
        """
        events = self._report.recovery_events
        return None if events is None else [dict(event) for event in events]

    @property
    def rows(self) -> int:
        return self._report.rows_processed

    @property
    def columns(self) -> int:
        return self._report.columns_detected

    @_functools.cached_property
    def column_profiles(self) -> dict[str, ColumnProfile]:
        """Column profiles as a ``name → ColumnProfile`` mapping.

        Because this is a mapping, iterating it yields column *names* (like any
        dict), not profile objects — ``for c in report.column_profiles`` gives
        strings. To iterate the profiles themselves use :attr:`profiles`, and to
        look one up by name index into this mapping (``report["amount"]`` also
        works). When a dataset has duplicate column names one profile shadows
        the other here; :attr:`profiles` preserves the full ordered list.
        """
        cols = self._report.column_profiles
        d = {col.name: col for col in cols}
        if len(d) != len(cols):
            _warnings.warn(
                f"Dataset has duplicate column names — {len(cols) - len(d)} "
                "column(s) shadowed in dict access. Use .profiles "
                "for the full list.",
                stacklevel=2,
            )
        return d

    @property
    def profiles(self) -> list[ColumnProfile]:
        """The column profiles as an ordered list of :class:`ColumnProfile`.

        Use this when you want to iterate the profile objects rather than their
        names::

            for col in report.profiles:
                print(col.name, col.null_percentage)

        Unlike :attr:`column_profiles` (a name-keyed mapping), this preserves
        every column, including duplicate names.
        """
        return list(self._report.column_profiles)

    @property
    def quality_score(self) -> float | None:
        v = self._report.quality_score
        return _r2(v)

    @property
    def quality(self) -> DataQualityMetrics | None:
        return self._report.quality

    @property
    def quality_status(self) -> str:
        """What happened to the quality computation.

        ``quality is None`` alone cannot say whether quality was never asked
        for or was asked for and broke, so every report carries the reason:

        ``computed``
            Quality was computed; :attr:`quality` holds the assessment.
        ``not_requested``
            The quality pack was deselected for this run.
        ``no_data``
            Requested, but no quality sample was supplied to the assembler.
            An empty sample is analyzed and reports ``computed``.
        ``withheld_by_projection``
            Requested, but every requested dimension measures whole rows and
            the run profiled a subset of columns.
        ``failed``
            Requested and attempted; the computation failed. The message is in
            :attr:`quality_error`.
        ``unrecorded``
            Loaded from a document written before this field existed.
        """
        return self._report.quality_status

    @property
    def quality_error(self) -> str | None:
        """The error a failed quality computation reported, else ``None``.

        Non-``None`` exactly when :attr:`quality_status` is ``failed``.
        """
        return self._report.quality_error

    @property
    def quality_sampled_dimensions(self) -> list[str] | None:
        """Metric components computed from a retained sample of the scanned rows.

        ``None`` when the report carries no quality assessment, or when it was
        loaded from a document written before dataprof recorded this. An empty
        list means every computed component saw every scanned row; ``None`` is
        a third answer rather than a synonym for that empty list.

        A bounded quality sample is how a profiler keeps memory flat over a
        large source, so a fully scanned file can still carry sampled quality
        numbers: :attr:`source_exhausted` and :attr:`sampling_applied` do not
        answer this. Uniqueness appears as its two components,
        ``key_uniqueness`` and ``duplicate_rows``, which can differ in
        provenance.
        """
        sampled = self._report.quality_sampled_dimensions
        return None if sampled is None else list(sampled)

    @property
    def quality_score_bounds(self) -> dict[str, _Any] | None:
        """Where the whole-source quality scores lie, when some were computed
        over a retained sample of the scanned rows.

        A dict with ``confidence_level``, ``overall_score`` and
        ``dimension_scores``. Each interval is ``{"lower": ..., "upper": ...}``
        on the 0-100 scale, or ``None`` for an exact dimension, an unassessed
        dimension, or a sampled dimension with no bound (a duplicate scan over
        a sample, an estimated count with no recorded floor, or an undecided
        outlier quartile boundary).

        Only dimensions that remain sampled carry an interval in
        ``dimension_scores``: the outlier component of accuracy (covering the
        quartiles a full scan would draw), validity over columns with a
        dominant semantic pattern, approximate uniqueness past the exact
        distinct-count limit, and the timeliness wide-table start/end pair
        fallback. Exact dimensions contribute their point scores to
        ``overall_score`` and carry ``None`` in ``dimension_scores``. All
        intervals hold at once with probability ``confidence_level``.

        ``None`` when every assessed score is exact, when there is no
        assessment, or when the report was loaded from a document that does
        not record bounds. A ``full_source`` quality gate decides a sampled
        score on this interval.
        """
        bounds = self._report.quality_score_bounds
        return None if bounds is None else _copy.deepcopy(dict(bounds))

    @property
    def quality_columns_without_value_checks(self) -> list[dict[str, str]] | None:
        """Columns whose values no value-level quality check read.

        Each entry is ``{"column": ..., "reason": ...}``, in column order. The
        one reason today is ``"nested"``: a struct, list or map column, whose
        values reach the checks only as a serialisation that differs by input
        path. Its nulls still count toward completeness and its values toward
        duplicate rows, but consistency, validity, accuracy, precision,
        timeliness and key uniqueness never read them, so those dimensions
        of :attr:`quality_score` say nothing about their values.

        An empty list means every column was checked. ``None`` when there is
        no quality assessment, or the report was loaded from a document
        written before 0.14, which did not record this.
        """
        columns = self._report.quality_columns_without_value_checks
        return None if columns is None else [dict(entry) for entry in columns]

    def _value_checks_note(self) -> str | None:
        """One line saying which columns the score's value checks skipped.

        ``None`` when every column was checked or the report does not say.
        """
        skipped = self.quality_columns_without_value_checks
        if not skipped:
            return None
        shown = [
            f"{_bounded(_one_line(entry['column']))} ({entry['reason']})"
            for entry in skipped[: self._MAX_NOTE_COLUMNS]
        ]
        if len(skipped) > len(shown):
            shown.append(f"+{len(skipped) - len(shown)} more")
        return (
            f"the quality score's value checks skipped {len(skipped)} of "
            f"{self.columns} columns: {', '.join(shown)}"
        )

    @property
    def metric_semantics(self) -> dict[str, str | dict[str, _Any]] | None:
        """How this report's measurements were defined.

        A dict of named definitions, such as
        ``{"text_length_unit": "unicode_scalar", "null_tokens": "common_markers",
        "accuracy_comparison": "exact_values"}``; the Python API reference
        lists every key. ``null_tokens`` is either ``"common_markers"`` or a
        fresh dict describing a version-1 null vocabulary definition.
        ``schema_version`` says whether a document validates, not whether two
        reports measured the same way: text lengths counted UTF-8 bytes through
        0.11; through 0.12 only empty, ``null`` and ``nan`` were nulls, pattern
        counts took every regex match, and skewness and kurtosis used another
        estimator, all with no change to the document's shape.

        ``None`` for a report loaded from a document written before dataprof
        recorded this, whose definitions are unknown rather than the current
        ones. A stored report keeps the value it was written with.
        """
        semantics = self._report.metric_semantics
        return None if semantics is None else _copy.deepcopy(semantics)

    @property
    def analysis_settings(self) -> dict[str, _Any] | None:
        """The analysis settings this report was profiled with that change
        what a score measures on unchanged data and are recorded nowhere else
        in it.

        ``pattern_locale`` is the locale detected patterns were ranked with,
        which the validity score reads, as its ISO 3166-1 alpha-2 code
        (``"IT"``), or ``"none"`` when no locale was given. :meth:`compare`
        lists it under ``configuration``, and a baseline ``check()`` decides
        a validity or overall drop only when both reports agree on it.

        ``columns`` is the column selection: ``{"selection": "all"}``, or
        ``{"selection": "listed", "names": [...]}`` for a ``columns=``
        projection, in the order given. A baseline ``check()`` reads it to
        tell a column the source lacks from one that was not selected.

        ``metric_packs`` lists the packs the run computed, ``"schema"``
        always among them, in the order ``schema``, ``statistics``,
        ``patterns``, ``quality``. Without ``"patterns"`` validity is not
        assessed and the overall score averages the other dimensions. A
        baseline ``check()`` whose reports both record it and disagree on
        ``"patterns"`` leaves the validity rule, and the overall rule when
        validity is assessed on one side only, ``setting_changed`` on
        ``metric_packs``. Absent from a report written before 0.14, which
        did not record it.

        ``temporal_pairs`` lists the start/end pairs ``temporal_pairs=``
        declared, as ``{"start": ..., "end": ...}``, sorted, each once:
        timeliness compares each pair once whatever order the list gives,
        but a reversed pair counts the opposite rows. Empty when none were
        declared. :meth:`compare` lists it under ``configuration``, and a
        baseline ``check()`` decides a timeliness or overall drop only when
        both reports declare the same pairs. Absent from a report written
        before 0.14, which recorded only the columns the pairs named.

        ``row_ignore_columns`` lists the columns excluded from whole-row
        measures (``duplicate_rows`` and the whole-row fingerprint behind
        ``max_unchanged_days``), sorted and deduplicated. Absent when none were
        ignored.

        ``None`` for a report loaded from a document written before dataprof
        recorded them: the settings are unknown, not the defaults.
        """
        settings = self._report.analysis_settings
        return None if settings is None else dict(settings)

    @property
    def composite_keys(self) -> list[dict[str, _Any]] | None:
        """Repeat counts and samples for the requested key groups.

        A group with a sensitive column has ``samples_withheld`` and no samples.
        """
        return self._report.composite_keys

    @property
    def groups(self) -> dict[str, _Any] | None:
        """Per-group profiles when ``group_by`` was requested, else ``None``."""
        groups = self._report.groups
        return None if groups is None else _copy.deepcopy(groups)

    @property
    def generator(self) -> dict[str, _Any] | None:
        """The dataprof build that produced this report.

        ``version`` is the package version. A development build carries the
        version of the release it follows, so where the build recorded them,
        ``commit`` is the full git hash it was compiled from and ``dirty``
        whether the compiled Rust sources had uncommitted changes. Both are
        absent from a build that did not record them, such as one from an
        sdist. :func:`dataprof.capabilities` reports the same for the
        installed build.

        ``None`` for a report loaded from a document written before dataprof
        recorded it. A stored report keeps the value it was written with.
        """
        generator = self._report.generator
        return None if generator is None else dict(generator)

    @property
    def row_fingerprint(self) -> str | None:
        """Order-independent fingerprint of whole rows, when available."""
        return self._report.row_fingerprint

    @property
    def source_identity(self) -> dict[str, _Any] | None:
        """Which data this report describes, beyond where it was read from.

        ``version`` is the version of the source the caller passed as
        ``source_version=`` to :func:`dataprof.profile` (or
        ``--source-version`` to ``python -m dataprof.check``), recorded
        verbatim. ``http`` is recorded on HTTP reads with ``pinned`` (bool)
        and, when the server sent them, verbatim ``etag`` and
        ``last_modified`` header values. ``content_sha256`` is the lowercase
        hex SHA-256 digest of the raw file or buffer bytes when every byte
        was hashed consistently. Parquet datasets record ``part_count``,
        ``parts_size_bytes`` and ``parts_sha256`` over filenames and sizes.

        ``None`` when nothing was recorded. A stored report keeps the value it
        was written with.
        """
        identity = self._report.source_identity
        if identity is None:
            return None
        copied = dict(identity)
        if "http" in copied and isinstance(copied["http"], dict):
            copied["http"] = dict(copied["http"])
        return copied

    @property
    def csv_metadata(self) -> dict[str, _Any] | None:
        """How a CSV source was split into fields.

        ``delimiter`` is the delimiter the reader used. ``delimiter_detection``
        is present when detection chose it, not ``csv_delimiter=``: the
        ``delimiter`` it chose, ``header_fields`` (the header's field count),
        and, when the choice was not clear, ``runner_up`` (another candidate
        that read the sample as well) or ``unlisted_delimiter`` (a character
        outside the candidates that splits the header and every sampled
        record alike). ``findings()`` warns about both. ``encoding`` is present
        for an explicitly selected CSV encoding.

        ``None`` for a source that is not CSV, and for a report loaded from a
        document written before dataprof recorded it.
        """
        metadata = self._report.csv_metadata
        if metadata is None:
            return None
        copied = dict(metadata)
        if "delimiter_detection" in copied:
            copied["delimiter_detection"] = dict(copied["delimiter_detection"])
        return copied

    def _record_source_version(self, source_version: str | None) -> ProfileReport:
        """Record ``source_version`` on a report this process just profiled."""
        if source_version is not None:
            # Every caller wraps a native report it has just built; a loaded
            # report keeps the identity it was written with and never gets here.
            _cast(_RustProfileReport, self._native_report)._record_source_version(source_version)
        return self

    @property
    def semantic_hint_bindings(self) -> list[dict[str, _Any]]:
        """Per-column evidence of how each semantic hint bound to the data.

        Empty unless ``positive_columns``/``identifier_columns``/
        ``temporal_columns``/``temporal_pairs`` were supplied. Each entry has
        ``column``, ``kind``, ``checked_values``, ``matched_values``, and
        ``exact``. A hint proven inert over the full data raises before a report
        is returned, so a report only ever carries bindings that matched
        something or whose evidence was sampled.
        """
        return list(self._report.semantic_hint_bindings)

    @property
    def low_sample_warning(self) -> bool:
        """True when the sample used was below the recommended minimum (10 rows).

        When set, treat ``quality_score`` and the per-dimension ratios as
        directional rather than reliable.
        """
        q = self._report.quality
        return bool(q is not None and q.low_sample_warning)

    @property
    def execution_time_ms(self) -> int:
        return self._report.scan_time_ms

    @property
    def throughput(self) -> float | None:
        return _r4(self._report.throughput_rows_sec)

    @property
    def memory_peak_mb(self) -> float | None:
        return _r2(self._report.memory_peak_mb)

    @property
    def truncation_reason(self) -> str | None:
        return self._report.truncation_reason

    @property
    def source_exhausted(self) -> bool:
        return self._report.source_exhausted

    @property
    def error_count(self) -> int:
        """Number of records skipped because they could not become rows.

        Nonzero means the profile is partial: for tolerant JSON/JSONL parsing
        (``jsonl_on_error="skip"``, the default) each record that is malformed,
        or that is valid JSON but not an object, is skipped and counted here
        rather than aborting the run. Zero means every record became a row.
        """
        return self._report.error_count

    @property
    def ragged_row_count(self) -> int | None:
        """Number of data rows whose field count differed from the header.

        Fresh reports always return an ``int`` (``0`` when no row was ragged).
        Nonzero means the source did not parse cleanly: flexible parsing
        recovered each row (dropping extra fields or padding missing ones to
        null), but the row is a structural violation. ``None`` means a loaded
        document omitted the field, so the count was not recorded.
        """
        return self._report.ragged_row_count

    @property
    def unterminated_quote(self) -> bool | None:
        """Whether a CSV source ended inside a quoted field.

        ``True`` means a quote was opened and never closed, so the last record
        read may hold every source row after it in one field. ``None`` means it
        was not checked: non-CSV input, a scan that stopped before the end of
        the source, or a report written before 0.12.
        """
        return self._report.unterminated_quote

    @property
    def nested_records(self) -> dict[str, _Any] | None:
        """Arrays of objects a JSON document holds under its keys.

        A document such as ``{"meta": {...}, "records": [{...}, ...]}`` is one
        record, so the objects of ``records`` are not rows of this report.
        ``arrays`` counts such arrays, and ``largest`` gives the one holding
        the most objects as ``{"pointer": "/records", "records": 100}``.
        ``{"arrays": 0}`` means the document was checked and has none.
        ``None`` means it was not checked: input that is not a JSON document
        (JSON Lines included), a document left unread under ``max_rows=0``, or
        a report written before 0.17.
        """
        return self._report.nested_records

    @property
    def _schema_version(self) -> int:
        """The schema version the report was written with; 0 before 0.10.

        Private: it lets a reader tell a field the writer never recorded from
        one it recorded as zero.
        """
        return self._report.schema_version

    @property
    def _ragged_row_count_recorded(self) -> bool:
        """Whether ``ragged_row_count`` is a count the writer recorded.

        Private, like ``_schema_version``: a document from before 0.10 did not
        count ragged rows, and a document that omits the field records none
        either.
        """
        return self._schema_version != 0 and self._report.ragged_row_count is not None

    @property
    def sampling_applied(self) -> bool:
        return self._report.sampling_applied

    @property
    def sampling_ratio(self) -> float | None:
        return _r4(self._report.sampling_ratio)

    @property
    def sampled_row_ranges(self) -> list[list[int]] | None:
        """Exact zero-based, half-open source row ranges, when recorded.

        ``None`` means no selection was recorded; an empty list means zero
        rows were selected. Capped Parquet profiles record their spread sample.
        """
        ranges = self._report.sampled_row_ranges
        return None if ranges is None else [list(bounds) for bounds in ranges]

    # -- Mapping protocol --

    def __getitem__(self, key: str) -> ColumnProfile:
        if not isinstance(key, str):
            raise TypeError("ProfileReport keys must be strings")
        profiles = self.column_profiles
        if key not in profiles:
            raise KeyError(key)
        return profiles[key]

    def __contains__(self, key: object) -> bool:
        if not isinstance(key, str):
            return False
        return key in self.column_profiles

    def __iter__(self) -> _Iterator[str]:
        return iter(self.column_profiles)

    def __len__(self) -> int:
        return self.columns

    # -- Export methods --

    def to_dict(self) -> dict:
        """Convert the report to a nested Python dict.

        All floating-point values are rounded: 2dp for ``0..100`` percentages,
        4dp for statistics and for ``0..1`` ratios such as ``uniqueness_ratio``,
        and moment statistics at most 12 significant digits.
        This is the historical flat summary, produced by the Rust runtime.
        Use :meth:`to_json` or JSON :meth:`save` for the complete persisted
        document. The summary carries ``schema_version``; see
        :meth:`from_dict` for the compatibility policy.
        """
        if self._native_report is not None:
            return _json.loads(self._native_report.summary_json())
        # Legacy flat documents lack full source and quality provenance, so
        # they never become a canonical runtime report. Rebuild the summary
        # from the accessors rather than echoing the input: the export must
        # agree with what the loader kept, dropped or normalized.
        return self._legacy_summary()

    def _legacy_summary(self) -> dict[str, _Any]:
        cols = [column_to_dict(col) for col in self._report.column_profiles]

        quality_dict = None
        q = self._report.quality
        if q is not None:
            quality_dict = {
                "overall_score": _r2(q.overall_quality_score()),
                "assessed_dimensions": q.assessed_dimensions(),
                "dimension_scores": {
                    name: _r2(score) for name, score in q.dimension_scores().items()
                },
                "low_sample_warning": bool(q.low_sample_warning),
            }
            # Absent before 0.14; kept absent so the summary reader keeps
            # reading "not sampled" as exact there (#1027).
            exact = self._report.quality_exact_dimensions
            if exact is not None:
                quality_dict["exact_dimensions"] = list(exact)
            # Absence is preserved: a document from a release that did not
            # record this must not round-trip as "nothing was sampled".
            sampled = self.quality_sampled_dimensions
            if sampled is not None:
                quality_dict["sampled_dimensions"] = sampled
            # Sampled components whose scored parts saw every row: without
            # them a gate or compare() reading this summary would treat an
            # exact score as sampled. Written only when non-empty, as Rust
            # writes it.
            diagnostic = self._report.quality_diagnostic_sampled_dimensions
            if diagnostic:
                quality_dict["diagnostic_sampled_dimensions"] = list(diagnostic)
            bounds = self.quality_score_bounds
            if bounds is not None:
                quality_dict["score_bounds"] = bounds
            skipped = self.quality_columns_without_value_checks
            if skipped is not None:
                quality_dict["columns_without_value_checks"] = skipped
            # The Rust summary always names the weights behind its score
            # (#749). A summary that did not record them keeps them absent:
            # the defaults the loader filled in would be a guess.
            if q._accessor.get("score_weights_recorded"):
                quality_dict["score_weights"] = dict(q.score_weights)
            for dimension in _QUALITY_DIMENSIONS:
                values = getattr(q, dimension)
                if values is not None:
                    quality_dict[dimension] = _round_dimension(values)

        document: dict[str, _Any] = {
            "schema_version": REPORT_SCHEMA_VERSION,
            "source": self._report.source,
            "source_type": self._report.source_type,
            **(
                {"source_format": self._report.source_format}
                if self._report.source_format is not None
                else {}
            ),
            **(
                {"columns_declared": self._report.columns_declared}
                if self._report.columns_declared is not None
                else {}
            ),
            "execution": {
                "engine": self._report.engine,
                "rows_processed": self._report.rows_processed,
                "columns_detected": self._report.columns_detected,
                "scan_time_ms": self._report.scan_time_ms,
                "source_exhausted": self._report.source_exhausted,
                "truncation_reason": self._report.truncation_reason,
                "bytes_consumed": self._report.bytes_consumed,
                "throughput_rows_sec": _r4(self._report.throughput_rows_sec),
                "memory_peak_mb": _r2(self._report.memory_peak_mb),
                "error_count": self._report.error_count,
                # Omitted when the loaded document did not record it, so a
                # saved and reloaded summary still reads it as unrecorded,
                # never as a measured zero (#1306 review).
                **(
                    {"ragged_row_count": self._report.ragged_row_count}
                    if self._ragged_row_count_recorded
                    else {}
                ),
                # Omitted when the loaded document did not record it, so the
                # gate reads the coverage as unrecorded, never as unsampled
                # (#1236).
                **(
                    {"sampling_applied": self._report.sampling_applied}
                    if self._report._accessor.get("sampling_applied_recorded")
                    else {}
                ),
                "sampling_ratio": _r4(self._report.sampling_ratio),
            },
            "columns": cols,
            "quality": quality_dict,
            "quality_status": _quality_status_document(self.quality_status, self.quality_error),
        }
        # Additive provenance is omitted when the document did not record it.
        events = self.recovery_events
        if events is not None:
            _cast(dict[str, _Any], document["execution"])["recovery_events"] = events
        ranges = self.sampled_row_ranges
        if ranges is not None:
            _cast(dict[str, _Any], document["execution"])["sampled_row_ranges"] = ranges
        unterminated_quote = self.unterminated_quote
        if unterminated_quote is not None:
            _cast(dict[str, _Any], document["execution"])["unterminated_quote"] = unterminated_quote
        nested_records = self.nested_records
        if nested_records is not None:
            _cast(dict[str, _Any], document["execution"])["nested_records"] = nested_records
        bindings = self.semantic_hint_bindings
        if bindings:
            document["semantic_hint_bindings"] = bindings
        semantics = self.metric_semantics
        if semantics is not None:
            document["metric_semantics"] = semantics
        if self._report.struct_parent_null_columns:
            document["struct_parent_null_columns"] = self._report.struct_parent_null_columns
        settings = self.analysis_settings
        if settings is not None:
            document["analysis_settings"] = settings
        keys = self.composite_keys
        if keys is not None:
            document["composite_keys"] = keys
        groups = self.groups
        if groups is not None:
            document["groups"] = groups
        generator = self.generator
        if generator is not None:
            document["generator"] = generator
        if self.row_fingerprint is not None:
            document["row_fingerprint"] = self.row_fingerprint
        identity = self.source_identity
        if identity is not None:
            document["source_identity"] = identity
        csv_metadata = self.csv_metadata
        if csv_metadata is not None:
            document["csv_metadata"] = csv_metadata
        return document

    def to_json(self, indent: int = 2) -> str:
        """Export the canonical Rust report document for lossless persistence.

        Unlike the convenience summary returned by :meth:`to_dict`, this keeps
        report identity, detailed source metadata and quality confidence.
        Loaded legacy flat documents retain their original document shape.
        """
        if self._native_report is not None:
            text = self._native_report.to_json()
            if indent == 2:
                return text
            return _json.dumps(_json.loads(text), indent=indent, ensure_ascii=False)
        return _json.dumps(self.to_dict(), indent=indent)

    def _records(self) -> list[dict[str, _Any]]:
        """Build enriched, rounded records for all columns."""
        return [_column_record(col) for col in self._report.column_profiles]

    def to_dataframe(self):
        """Convert column profiles to a pandas DataFrame.

        Includes all available statistics (numeric, text, pattern) with
        proper rounding. Requires pandas.
        """
        try:
            import pandas as pd
        except ImportError:
            raise ImportError(
                "pandas is required for to_dataframe(). Install it with: uv pip install pandas"
            ) from None

        return pd.DataFrame(self._records())

    def to_polars(self):
        """Convert column profiles to a polars DataFrame.

        Same enriched columns as to_dataframe(). Requires polars.
        """
        try:
            import polars as pl
        except ImportError:
            raise ImportError(
                "polars is required for to_polars(). Install it with: uv pip install polars"
            ) from None
        return pl.DataFrame(self._records())

    def to_arrow(self):
        """Convert column profiles to a PyArrow Table.

        Same enriched columns as to_dataframe(). Requires pyarrow.
        """
        try:
            import pyarrow as pa
        except ImportError:
            raise ImportError(
                "pyarrow is required for to_arrow(). Install it with: uv pip install pyarrow"
            ) from None
        return pa.Table.from_pylist(self._records())

    def describe(self) -> _Any:
        """Transposed statistical summary, similar to pandas DataFrame.describe().

        Rows are stats (count, null%, unique, mean, std, min, 25%, 50%, 75%,
        max, min_length, max_length, avg_length). Columns are dataset columns.
        Returns a pandas DataFrame if pandas is available, otherwise a
        dict-of-dicts.
        """
        summary: dict[str, dict[str, _Any]] = {}
        for col in self._report.column_profiles:
            q = _round_quartiles(col.quartiles)
            d: dict[str, _Any] = {
                "count": col.total_count,
                "null%": _r2(col.null_percentage),
                "unique": col.unique_count,
                "mean": _rstat(col.mean),
                "std": _rstat(col.std_dev),
                "min": _r4(col.min),
                "25%": q["q1"] if q else None,
                # Small samples compute a median without full quartiles;
                # fall back so 50% matches the median shown elsewhere.
                "50%": q["q2"] if q else _r2(col.median),
                "75%": q["q3"] if q else None,
                "max": _r4(col.max),
                "min_length": col.min_length,
                "max_length": col.max_length,
                "avg_length": _r4(col.avg_length),
                "true_count": col.true_count,
                "false_count": col.false_count,
                "true_ratio": _r4(col.true_ratio),
            }
            summary[col.name] = d

        try:
            import pandas as pd

            return pd.DataFrame(summary)
        except ImportError:
            return summary

    def starter_policy(self) -> dict[str, _Any]:
        """Derive a conservative, deterministic starter policy from this report.

        Returns a JSON-serializable dict of :meth:`check` keyword arguments
        that can be passed directly as ``new_report.check(baseline=self, **policy)``
        or saved to a JSON file for ``python -m dataprof.check --policy``.

        Includes only rules that this baseline has enough evidence to evaluate
        under ``scope="full_source"``: ``min_rows``, ``forbid_removed_columns``,
        ``column_types`` (for columns with at least one non-null value), and on
        a full read: ``max_row_count_drop`` (5%), ``unique_columns`` and
        ``max_null_count_increase`` (0) on exact, non-null integer, date
        and declared identifier columns with at least 50 rows,
        ``max_null_percentage_increase`` (5 points) on the other
        columns with no nulls over at least 50 rows,
        ``forbid_date_regression`` on date columns with recorded date bounds, and
        ``forbid_findings=["ragged_rows"]`` for clean CSV baselines. A text key
        gets the key rules only when ``identifier_columns`` declares it, and the
        new report then needs the same ``identifier_columns``.
        """
        from ._gate import _derive_starter_policy

        return _derive_starter_policy(self)

    def for_promotion(self, baseline: ProfileReport) -> ProfileReport:
        """Return a copy of this report prepared for promotion as the next baseline.

        For each date column whose newest date did not advance past ``baseline``'s,
        the promoted report carries the smaller of ``baseline``'s carried lag and
        this report's lag so a stalled feed cannot creep across repeated promotions.

        While the content is the same as ``baseline``'s, the promoted report also
        keeps the day it was first seen (``content_seen`` in the saved JSON), which
        ``check(max_unchanged_days=...)`` counts from.
        """
        if not isinstance(baseline, ProfileReport):
            raise TypeError(
                f"baseline must be a dataprof ProfileReport, got {type(baseline).__name__}"
            )
        if self._native_report is None:
            raise ValueError(
                "for_promotion() needs a report profiled by dataprof or loaded from the "
                "JSON that save() and to_json() write; this one was loaded from a "
                "flat to_dict() summary."
            )
        return ProfileReport(self._native_report.for_promotion(baseline._delta_input()))

    def check(
        self,
        *,
        policy: str | _os.PathLike[str] | _Mapping[str, _Any] | None = None,
        min_rows: int | None = None,
        min_quality_score: float | None = None,
        min_dimension_scores: _Mapping[str, float] | None = None,
        max_null_percentage: _Mapping[str, float] | float | None = None,
        max_null_count: _Mapping[str, int] | int | None = None,
        max_invalid_percentage: _Mapping[str, float] | None = None,
        max_invalid_count: _Mapping[str, int] | None = None,
        max_duplicate_rows: int | None = None,
        unique_columns: _UniqueColumns | None = None,
        max_date_age: _Mapping[str, int] | None = None,
        max_date_gap: _Mapping[str, int] | None = None,
        min_value: _Mapping[str, float] | None = None,
        max_value: _Mapping[str, float] | None = None,
        column_types: _Mapping[str, str] | None = None,
        allowed_values: _Mapping[str, _Sequence[_Any]] | None = None,
        require_metrics: _Sequence[str] | None = None,
        scope: str = _SCOPE_UNSET,
        baseline: ProfileReport | None = None,
        allow_missing_baseline: bool = _ALLOW_MISSING_BASELINE_UNSET,
        max_quality_score_drop: float | None = None,
        max_dimension_score_drops: _Mapping[str, float] | None = None,
        max_null_percentage_increase: _Mapping[str, float] | float | None = None,
        max_null_count_increase: _Mapping[str, int] | int | None = None,
        forbid_value_changes: _Sequence[str] | None = None,
        forbid_new_values: _Sequence[str] | None = None,
        forbid_date_format_changes: _Sequence[str] | None = None,
        forbid_date_regression: _Sequence[str] | None = None,
        max_date_lag_increase: _Mapping[str, int] | None = None,
        max_unchanged_days: int | None = None,
        max_distinct_drop: _Mapping[str, float] | float | None = None,
        max_mean_change: _Mapping[str, float] | None = None,
        max_row_count_drop: float | None = None,
        max_row_count_growth: float | None = None,
        require_columns: _Sequence[str] | None = None,
        exact_columns: _Sequence[str] | None = None,
        forbid_removed_columns: bool = _FORBID_REMOVED_COLUMNS_UNSET,
        forbid_added_columns: bool = _FORBID_ADDED_COLUMNS_UNSET,
        forbid_findings: _Sequence[str] | None = None,
        groups: _Mapping[str, _Any] | None = None,
        timeliness_clock: str = _TIMELINESS_CLOCK_UNSET,
    ) -> _QualityGateResult:
        """Evaluate a quality policy against this report.

        Returns a :class:`~dataprof._gate.QualityGateResult`: structured,
        deterministic data. Nothing is printed, the process is not exited, and
        the report is not modified, so this composes into any orchestrator::

            result = report.check(
                min_quality_score=90,
                max_null_count={"customer_id": 0},
                max_null_percentage={"*": 20},
                require_metrics=["quality"],
            )
            if not result.passed:
                for violation in result.violations:
                    print(violation.code, violation.message)

        The verdict is three-valued. ``"fail"`` means a requirement was
        conclusively violated; ``"inconclusive"`` means nothing was violated
        and something could not be checked; ``"pass"`` means everything was
        checked and met. ``result.passed`` is True only for ``"pass"``, so an
        unanswerable gate never reads as a green one.

        Args:
            policy: Path (``str`` or :class:`os.PathLike`) to a UTF-8 JSON
                policy file (with an optional leading BOM), or a mapping with
                the same keys and JSON values (such as
                :meth:`starter_policy`'s result), read through the same
                strict loader as ``python -m dataprof.check --policy``:
                unknown keys, duplicate keys, and quoted thresholds are
                refused, and errors name the file. Every keyword passed
                alongside ``policy`` replaces the file's value for that key in
                full, including a keyword passed with its default value (such
                as ``scope="full_source"`` or
                ``allow_missing_baseline=False``); a keyword passed as
                ``None`` leaves the file's value. Keywords the file cannot set
                (``baseline``) combine with it. A file that sets the CLI
                ``promote`` checkpoint option raises ``ValueError``; save the
                passing report with :meth:`save` instead.
            min_rows: Floor for the number of rows the scan read, so an empty
                or truncated extract fails instead of passing every other
                check. A scan that read this many rows passes even when it
                stopped early; one that read fewer fails, unless it stopped
                early under ``"full_source"`` scope, which leaves the check
                unevaluated.
            min_quality_score: Floor for the overall score, 0-100.
            min_dimension_scores: Floor per ISO 25012 dimension, 0-100.
            max_null_percentage: Ceiling for a column's null percentage,
                0-100. A mapping keyed by column name, where ``"*"`` sets the
                limit for every column without its own entry; a bare number is
                the same as ``{"*": number}``. Decided at the two decimals it
                is shown at, so above 20,000 rows a zero limit lets one null
                through; use ``max_null_count`` for "no nulls".
            max_null_count: Ceiling for a column's null count, decided on the
                exact count. Same mapping shape as ``max_null_percentage``.
                ``{"customer_id": 0}`` states "no nulls" at any row count.
            max_invalid_percentage: Ceiling for the percentage (0-100) of a
                column's non-null values that did not parse as its type, read
                from ``invalid_count``: ``{"votes": 0}``. One
                ``max_invalid_percentage`` check per named column, in
                column-name order; there is no ``"*"`` form. A column whose
                ``invalid_count`` is ``None`` (statistics skipped, or a string,
                identifier, boolean, or nested column) or that has no non-null
                values is ``not_assessed``, never a pass. ``0`` over at least
                one non-null value passes. Decided at two decimal places, and
                under ``"full_source"`` requires a complete scan, so above
                20,000 values a zero limit lets one through; use
                ``max_invalid_count`` for "every value parsed".
            max_invalid_count: Ceiling for the exact count of a column's
                non-null values that did not parse as its type:
                ``{"votes": 0}`` states "every value parsed" at any row count.
                Named columns only, like ``max_invalid_percentage``, and
                ``not_assessed`` where ``invalid_count`` is ``None``. Under
                ``"full_source"`` a partial scan is ``evidence_incomplete``
                either way, because more rows can change the column's type.
            max_duplicate_rows: Ceiling for the exact duplicate-row count.
                An estimate leaves this check ``approximate_count`` under either
                scope. Profile again with ``duplicate_rows_exact_limit`` set
                to at least the number of rows checked.
            unique_columns: Columns whose non-null values must not repeat,
                such as a business key: ``["order_id"]``. One
                ``unique_column`` check per name, in name order, observing
                the column's non-null values minus its distinct values
                against an allowance of zero. Whole-row duplicates miss a
                reused key whenever another column differs. Nulls never
                repeat; use ``max_null_count`` to rule them out. A repeat the
                scan witnessed fails under any scope, and none passes under
                ``"full_source"`` only when every row was read. A distinct
                count that is an estimate (past one million distinct values,
                or sooner under memory pressure) or not recorded as exact
                is ``approximate_count``, and a column with no distinct
                count (a nested column) is ``not_assessed``. Independent of
                the ``identifier_columns`` profiling option, which picks the
                key the uniqueness score and the ``key_duplicates`` finding
                read; declaring one does not imply the other.
                An ordered group, for example ``["id", ["country", "year"]]``,
                adds a ``unique_key`` check over the corresponding
                ``composite_keys`` entry. Request that group with
                ``unique_keys=[["country", "year"]]`` when profiling. Even a
                group of one uses the tuple tracker. All-null tuples are
                skipped. A witnessed repeat fails and includes repeat counts
                and up to five tuples. Passing requires an exact count, and
                with ``scope="full_source"`` a complete scan, as for a single
                column. Set ``unique_keys_exact_limit`` when a bounded
                count cannot decide the check.
            max_date_age: Days a column's newest date (its ``max_datetime``)
                may lie before the timeliness reference date the report
                recorded, so a feed that stopped moving fails:
                ``{"published_at": 3}``. The reference date is the profiling
                call's ``reference_date``, or the run's date when none was
                given, and the age is counted in calendar days. A date after
                the reference date is fresh. A newest date read on part of a
                source can only be overtaken by a newer one, so under
                ``"full_source"`` a fresh date passes on a capped or sampled
                read when the source declared a date type (an Arrow date or
                timestamp, a pandas ``datetime64``); a date column typed from
                text is ``evidence_incomplete`` there, since the rows not read
                may type it as text. A stale date fails only when every row
                was read and the column's date statistics saw every value;
                otherwise it is ``evidence_incomplete``. Slash dates are read
                in a day and month order decided from the values read, so a
                fresh one whose statistics left values out is
                ``evidence_incomplete`` while those values could still change
                that order. A column with no newest date (not typed as a date,
                all null) is ``not_assessed``.
            max_date_gap: Days the largest gap between a column's
                consecutive distinct dates may span, so a daily file that lost
                a period from the middle of its range fails:
                ``{"published_at": 1}`` allows no missing day. The gap is the
                column's ``largest_gap``, read over every value profiled.
                Unread rows can fill a gap or open a new one at either edge,
                so under ``"full_source"`` the rule decides only when every
                row was read and the column's date statistics saw every
                value; otherwise it is ``evidence_incomplete`` either way. A
                column with no gap recorded (not typed as a date, all null, a
                report from before 0.14) is ``not_assessed``.
            min_value: Inclusive lower bound per numeric column:
                ``{"amount": 0}``. One ``min_value`` check per named column,
                in column-name order; there is no ``"*"`` form. An observed
                minimum below the bound fails under either scope and on any
                evidence; a minimum within the bound passes on a complete scan
                or under ``"observed"`` scope only when ``invalid_count`` is
                ``0``. When non-null values failed to parse and were excluded
                from numeric statistics (or ``invalid_count`` was not
                recorded), a bound within the parsed extremes is
                ``not_assessed`` under either scope, naming the excluded count.
                Otherwise it is ``evidence_incomplete`` under ``"full_source"``
                when the scan left rows out. Integer and decimal columns with
                ``stats.exact`` compare their exact minimum against the bound
                without rounding through ``f64``; float columns compare at the
                4-decimal precision the report serializes (for example,
                ``-0.00001`` shows as ``0.0`` and passes ``min_value=0``).
                Non-numeric columns (text, date, boolean, nested) and columns
                with no numeric statistics are ``not_assessed``; dates are out
                of scope here. The bound is compared as its shortest decimal
                form, the way Python prints the float, so ``0.1`` matches a
                decimal ``0.10``; a bound that form does not spell is refused
                (``2**53 + 1``, ``2**60`` or ``2.0**60``, a ``Decimal`` with
                more digits than a float keeps).
            max_value: Inclusive upper bound per numeric column:
                ``{"amount": 1e6}``. Upper-bound counterpart to
                ``min_value``, with the same precision, evidence, invalid-value,
                and non-numeric rules. Rejects non-finite bounds and
                ``min_value > max_value`` on the same column.
            column_types: Declared inferred type per named column:
                ``{"id": "integer", "amount": "float"}``. One ``column_type``
                check per named column, in column-name order; needs no
                baseline and has no ``"*"`` form. Valid type names are
                ``"string"``, ``"identifier"``, ``"integer"``, ``"float"``,
                ``"date"``, ``"boolean"``, and ``"nested"``. A declared
                ``"string"`` also accepts an inferred ``"identifier"``; a
                declared ``"identifier"`` requires ``"identifier"`` exactly.
                An absent column is ``column_not_profiled``, and a column
                with no non-null values (all null or zero rows) is
                ``not_assessed`` because it establishes no type. Under
                ``"full_source"``, a column whose source declared a fixed
                non-text type (such as Arrow ``int64`` or ``decimal128``)
                decides on any scan, whereas a text-inferred column is
                ``evidence_incomplete`` on a partial scan. Under
                ``"observed"``, the rule decides on what was read. When the
                check fails on a column with ``invalid_count > 0``, the
                message names the count of non-null values that did not parse.
            require_metrics: Metrics that must have been analyzed at all:
                ``"quality"`` for the assessment as a whole, or a dimension
                name. Without this, a report with no assessment leaves the
                related checks unevaluated rather than failed.
            scope: ``"full_source"`` (the default) states the requirements
                about the entire source, so a truncated or sampled scan leaves
                them unevaluated unless it already witnessed a violation.
                ``"observed"`` limits them to the population measured.
                An estimated count leaves a count check unevaluated under
                either scope.
            baseline: A saved report to measure change from, such as
                yesterday's run. The rules about change below need one; the
                other rules ignore it. It may be loaded from a flat
                ``to_dict()`` summary, which leaves what it did not record
                unrecorded.
                If Arrow struct parent nulls changed a column's null count,
                the affected drift rules need the same parent-null definition
                on both Arrow-capable reports.
            allow_missing_baseline: When True and baseline is None, record change
                rules as not applicable and let the absolute rules decide the verdict.
            max_quality_score_drop: How many points the overall score may
                fall below the baseline's, 0-100. Under ``"full_source"``, a
                score computed over a retained sample is read as its
                ``quality_score_bounds`` interval on either side.
            max_dimension_score_drops: The same per ISO 25012 dimension.
            max_null_percentage_increase: How many points a column's null
                percentage may rise above the baseline's, 0-100. A mapping
                keyed by column name, where ``"*"`` sets the limit for every
                other column both reports profiled; a bare number is the same
                as ``{"*": number}``. A column only this report has is checked
                only when named.
            max_null_count_increase: How many nulls a column may gain over
                the baseline's, a whole number. Same mapping shape as
                ``max_null_percentage_increase``. Decided on the exact
                ``null_count`` of both sides, so one new null fails a limit of
                0 at any row count, where the percentage rule compares changes
                rounded to two decimals.
            max_distinct_drop: How far a column's distinct count may fall,
                in percent (0-100) of the baseline's count, as a key that
                suddenly repeats. Same mapping shape as
                ``max_null_percentage_increase``. Fewer rows alone are not a
                collapse: the check fails only when the column's distinct
                share of non-null values also fell by more than that
                percentage of the baseline's share. Decided on exact counts
                only, so a count either side estimated, or did not record as
                exact, leaves it ``approximate_count``.
            max_mean_change: How far a numeric column's mean may move, up or
                down, in percent (0 or more) of the baseline's mean, keyed by
                column name: ``{"amount": 10}``. Catches values that all shrank
                or grew where nulls, rows and distinct values held. There is
                no ``"*"`` form, since the mean of an identifier or a counter
                moves on healthy data. Compares the means as the report shows
                them. A baseline mean of 0 passes a mean that is still 0 and
                otherwise leaves the check ``zero_baseline``. A mean that left
                out values that are not finite numbers, on either side, leaves
                it ``not_assessed``.
            max_row_count_drop: How far the row count may fall, in percent
                (0-100) of the baseline's ``rows_processed``, as a truncated
                extract. A scan that stopped early read a lower bound of its
                source's rows, so under ``"full_source"`` an incomplete scan
                of this report still decides a pass, an incomplete baseline
                still decides a failure, and the other outcome is
                ``evidence_incomplete``. An allowance of 100 passes whatever
                the scans missed, since a count cannot fall by more. A
                different column set does not stop it: a file wiped to a
                blank line or republished under a new header is decided.
            max_row_count_growth: How far the row count may grow, in percent
                of the baseline's, 0 or more, as a join that fans out or a
                file published twice. The mirror of ``max_row_count_drop``:
                an incomplete scan of this report still decides a failure,
                and an incomplete baseline a pass.
            forbid_value_changes: Literal column names whose canonical values
                must match the baseline. The check needs comparable fingerprints
                from complete reads on both sides. It detects accidental changes.
            forbid_date_format_changes: Date columns that must keep to the baseline's
                text formats (0.17+). One value in a new format fails. Padding is ignored.
                If the baseline's slash dates prove no day and month order, either
                order alone passes.
            forbid_date_regression: Literal date column names whose newest date
                (``max_datetime``) must not move earlier than the baseline's.
                Equal and later dates pass; an earlier date fails with the
                negative calendar-day delta. Pair with ``max_date_lag_increase``
                or a lag-aware ``max_date_age`` ceiling to catch both frozen
                feeds and backward rollbacks inside the lag window. Under
                ``"full_source"``, a pass requires complete baseline evidence
                and a settled current column (native date type or complete
                scan, plus settled slash-date order), while a failure requires
                complete current evidence and a settled baseline column.
            max_date_lag_increase: Days a date column's lag behind the
                timeliness reference date (``reference_date - max_datetime``)
                may exceed the baseline's carried lag: ``{"updated_at": 2}``.
                One ``max_date_lag_increase`` check per named column, in name
                order; there is no ``"*"`` form. A source with a stable
                publication lag passes without hand-tuning ``max_date_age``.
                When promoted with :meth:`for_promotion` (or ``--promote``), a
                stalled column carries its baseline lag forward so repeated
                promoted runs fail once cumulative staleness exceeds the limit.
                A baseline from before 0.16 without ``date_lag_days`` is
                ``not_in_baseline``.
            max_unchanged_days: Days the whole content may stay the same, for
                a source expected to refresh: ``35`` for a monthly file. It
                needs no date column. The content is the same when both
                reports record the same ``content_sha256``, or the same row
                count, columns and whole-row fingerprint, whatever the row
                order. The days run from when the content was first seen,
                which :meth:`for_promotion` (or ``--promote``) carries while
                it stays the same. Content that cannot be compared, such as a
                partial read, is not evaluated. Matching column values alone
                cannot establish unchanged rows in an older baseline.
            require_columns: Columns this report must have; needs no baseline.
                One check per name, in name order.
            exact_columns: Exact set of columns the source must have (order
                ignored; needs no baseline). Fails on each missing declared
                column (``expected`` ``{"comparison": "present"}``) and on
                each extra column in the report (``expected``
                ``{"comparison": "absent"}``), in sorted name order. An empty
                list is refused. Under ``"full_source"``, a report whose
                profiled columns may not be all of its source's (a
                ``columns=`` projection, an unrecorded selection, or an
                incomplete scan of a source that does not declare its columns
                up front) adds an unevaluated check with ``column=None``, so
                it never passes unseen; an already-observed extra column still
                fails.
            forbid_removed_columns: Require every column the baseline profiled
                to be profiled still. One check per baseline column.
            forbid_added_columns: Allow no column the baseline did not profile:
                a closed schema. One check per column of this report.
            forbid_findings: Codes of :meth:`findings`, such as
                ``"locale_numbers"``: the report must hold no finding with
                one, derived at the :meth:`findings` default thresholds.
                One ``forbid_finding`` check per code, in code order,
                carrying the findings it found. Under ``"full_source"``, a
                finding about how the source was read (``partial_scan``,
                ``delimiter_ambiguous``, ``header_not_split``,
                ``nested_records``) is decided on any scan, except
                ``nested_records`` on a JSON document left unread under
                ``max_rows=0``; one rows witness (``duplicate_rows``,
                ``key_duplicates``, ``future_dates``,
                ``temporal_order_violations``, ``ragged_rows``,
                ``records_skipped``, ``unterminated_quote``) fails a partial
                scan but passes only a complete one; one about a share of
                a column's values (``null_heavy``, ``all_null``,
                ``constant_column``, ``mixed_types``, ``locale_numbers``,
                ``ambiguous_dot_grouping``, ``numeric_dates``, ``sensitive_pattern``) is
                decided only on a complete scan.
                A rule :meth:`findings` lists in ``not_evaluated`` that
                found nothing leaves the check ``finding_not_evaluated``,
                with its entries under ``rules``. Needs no baseline.
            groups: Rules for each group of a report profiled with
                ``group_by``: ``{"max_date_age": {"date": 3}, "require":
                ["EMEA", "APAC"], "exclude": ["2019"], "overrides": [{"group":
                "west", "max_date_age": {"date": 21}}], "forbid_removed":
                True}``. A rule inside is
                the ``check()`` rule of the same name read on one group's rows,
                as the same key of a policy file: ``min_rows``, the null,
                invalid-value, date, value, type, distinct and row-count
                rules, and ``unique_columns`` with single columns. It gives
                one check per group, whose ``group`` names it.
                ``require`` lists keys that must have rows, ``None`` for the
                null key, and ``forbid_removed`` keeps every group the
                baseline lists. ``exclude`` leaves named groups out of the
                per-group rules and ``forbid_removed`` (each stays
                visible in the result, never as passed, and ``require`` still
                holds), and
                ``overrides`` merges per-rule, per-column limits for named
                groups on top of the shared rules (an override that matches no
                group fails a full scan). A rule about the whole table, such as a score
                or a finding, is refused here.
                A group the scan did not reach never passes unseen: a
                ``groups_listed`` check says whether every group was listed,
                and under ``"full_source"`` a partial scan leaves it, and a
                missing group, ``evidence_incomplete``. A report without
                groups, or with none listed (over ``group_limit``, or a
                sensitive grouping column), is ``groups_unavailable``. Rules
                about change compare the group with the baseline's group of
                the same key, and do not apply to a group that is new.
            timeliness_clock: How the timeliness clocks of the baseline and
                this report may differ, for the overall and timeliness score
                drop rules. ``"fixed"`` (the default) needs the same
                reference date on both sides, as when every run passes the
                same ``reference_date``. ``"rolling"`` lets two rolling
                clocks, each read on its own run day, have different dates,
                and compares the scores as measured. Under either, the time
                zone and the maximum age must match, and a clock either side
                did not record leaves the rule ``setting_unrecorded`` on the
                setting ``timeliness_clock``.

        A missing column fails a column rule only when the side without it
        shows its source lacks it: it recorded its column selection, the
        selection included the column, and its column set covers the whole
        source. A CSV header, a Parquet schema, a DataFrame or a query result
        lists every column however few rows were read; for JSON, JSONL and
        streams only a scan of every record does. Otherwise the check is
        unevaluated: ``setting_changed`` or ``setting_unrecorded`` on the
        setting ``columns``, ``column_not_profiled`` for a required column the
        run did not select, or ``evidence_incomplete``.

        A rule about change is decided only when both reports measured the
        same thing the same way. Otherwise it is unevaluated, with the reason
        in the check: ``not_in_baseline``; ``schema_changed`` for a score
        when the column sets differ (a column's own rule still decides);
        ``definition_not_comparable`` for a ``metric_semantics`` key the rule
        depends on for these two runs; ``setting_changed`` or ``setting_unrecorded`` for a
        setting that moves the score on unchanged data, such as a semantic
        hint; or, under ``"full_source"``, ``evidence_incomplete`` when either
        side does not cover its whole source. A score drop rule reads a
        score computed over a retained sample of a fully read source as its
        recorded interval, and is decided when every change the two sides'
        intervals allow lies on one side of the allowance; the check records
        them as ``bounds`` and ``baseline["bounds"]``. ``result.baseline`` names both
        reports and how their columns differ, and its ``diagnostics`` list
        each column added, removed, retyped or now all null, which never move
        the verdict.

        ``result.generator`` and ``result.source_identity`` name the build
        that wrote this report and the caller's version of its source, each
        ``None`` when the report did not record it.

        Raises:
            ValueError: the policy is unevaluable as written -- a threshold
                outside 0-100, an unknown dimension name, a rule about change
                without a baseline (unless ``allow_missing_baseline`` is
                True), or no requirement at all. A misconfigured
                gate is not a failing dataset. Also raised when ``policy``
                cannot be read, fails the strict policy-file loader (invalid
                UTF-8 or JSON, unknown or duplicate keys, quoted thresholds),
                or sets the CLI ``promote`` checkpoint option; for a report
                loaded from a flat ``to_dict()`` summary, which the Rust gate
                cannot read (the baseline may be one); or for an unknown
                findings code in ``forbid_findings``.
            TypeError: ``policy`` is not a ``str`` or ``os.PathLike[str]``, or
                ``baseline`` is not a :class:`ProfileReport`.
        """
        if baseline is not None and not isinstance(baseline, ProfileReport):
            raise TypeError(
                f"baseline must be a dataprof ProfileReport, got {type(baseline).__name__}"
            )
        keywords: dict[str, _Any] = {
            "min_rows": min_rows,
            "min_quality_score": min_quality_score,
            "min_dimension_scores": min_dimension_scores,
            "max_null_percentage": max_null_percentage,
            "max_null_count": max_null_count,
            "max_invalid_percentage": max_invalid_percentage,
            "max_invalid_count": max_invalid_count,
            "max_duplicate_rows": max_duplicate_rows,
            "unique_columns": unique_columns,
            "max_date_age": max_date_age,
            "max_date_gap": max_date_gap,
            "min_value": min_value,
            "max_value": max_value,
            "column_types": column_types,
            "allowed_values": allowed_values,
            "require_metrics": require_metrics,
            "scope": scope,
            "allow_missing_baseline": allow_missing_baseline,
            "max_quality_score_drop": max_quality_score_drop,
            "max_dimension_score_drops": max_dimension_score_drops,
            "max_null_percentage_increase": max_null_percentage_increase,
            "max_null_count_increase": max_null_count_increase,
            "forbid_value_changes": forbid_value_changes,
            "forbid_new_values": forbid_new_values,
            "forbid_date_format_changes": forbid_date_format_changes,
            "forbid_date_regression": forbid_date_regression,
            "max_date_lag_increase": max_date_lag_increase,
            "max_unchanged_days": max_unchanged_days,
            "max_distinct_drop": max_distinct_drop,
            "max_mean_change": max_mean_change,
            "max_row_count_drop": max_row_count_drop,
            "max_row_count_growth": max_row_count_growth,
            "require_columns": require_columns,
            "exact_columns": exact_columns,
            "forbid_removed_columns": forbid_removed_columns,
            "forbid_added_columns": forbid_added_columns,
            "forbid_findings": forbid_findings,
            "groups": groups,
            "timeliness_clock": timeliness_clock,
        }
        policy_path: str | None = None
        overridden: set[str] = set()
        if policy is not None:
            if isinstance(policy, _Mapping):
                policy_path = "<policy mapping>"
                file_keywords = _load_policy_mapping(policy)
            else:
                policy_path = _normalize_pathlike(policy, arg_name="policy")
                file_keywords = _load_policy_file(policy_path)
            if file_keywords.pop("promote", None) is not None:
                raise ValueError(
                    f"policy file {policy_path}: 'promote' is a python -m dataprof.check "
                    "checkpoint option; check() does not write files. Save the passing report "
                    "with report.save(path) instead."
                )
            merged = dict(_CHECK_POLICY_DEFAULTS)
            merged.update(file_keywords)
            for key, value in keywords.items():
                if value is not None and not isinstance(value, _Unset):
                    merged[key] = value
                    overridden.add(key)
            keywords = merged
        else:
            keywords = {
                key: value.default if isinstance(value, _Unset) else value
                for key, value in keywords.items()
            }
        try:
            gate_policy = _Policy(
                **keywords,
                baseline=None if baseline is None else baseline._delta_input(),
            )
        except _PolicyFieldError as exc:
            if exc.key == "baseline":
                raise ValueError(
                    f"{exc}: pass baseline=ProfileReport.load('baseline.json')"
                ) from None
            if policy_path is not None and not _error_from_override(exc.key, overridden):
                raise ValueError(f"policy file {policy_path}: {exc}") from None
            raise
        except ValueError as exc:
            if policy_path is not None and not overridden:
                raise ValueError(f"policy file {policy_path}: {exc}") from None
            raise
        return gate_policy.evaluate(self._native_report)

    def findings(
        self,
        *,
        null_heavy_percentage: float | None = None,
        mixed_types_percentage: float | None = None,
    ) -> _FindingsResult:
        """Derive structured, prioritized findings from this report.

        Answers "what deserves attention?" without inventing thresholds at the
        call site::

            for finding in report.findings():
                print(finding.severity, finding.code, finding.column, finding.evidence)

        Each finding carries a stable ``code``, a ``severity`` (``"warning"``
        or ``"info"``), the ``column`` it concerns when it concerns one, the
        ``evidence`` that caused it, and a fixed ``summary`` sentence. No
        finding carries a raw cell value, though the pointer of
        ``nested_records`` names keys of the document. Findings are interpretation, not
        cleaning advice, and they are derived on demand rather than stored, so
        a loaded report yields the same findings as the one that was saved.

        A rule whose input the report does not carry, such as patterns that
        were not detected or a quality assessment that was not requested,
        produces no finding and is listed in ``result.not_evaluated`` with the
        reason. An empty ``result.findings`` is a clean result only for the
        rules not listed there, so ``bool(result)`` raises rather than
        answering.

        Findings describe the rows the report read; a truncated or sampled
        scan adds a ``partial_scan`` finding instead of withholding the rest.
        For a pass/fail decision about the whole source, use :meth:`check`.

        Args:
            null_heavy_percentage: Report a column as ``null_heavy`` when its
                null percentage is at least this, 0-100 exclusive of 0.
                Defaults to 20, the threshold ``to_llm_context()`` flags at.
            mixed_types_percentage: Report a column as ``mixed_types`` when the
                values outside its dominant lexical type are at least this
                share of those classified, 0-100 exclusive of 0. Defaults to 5.

        Raises:
            ValueError: a threshold is not a percentage above 0 and at most 100.
        """
        return _evaluate_findings(
            self,
            null_heavy_percentage=null_heavy_percentage,
            mixed_types_percentage=mixed_types_percentage,
        )

    def quality_summary(self) -> dict[str, _Any]:
        """Single-row quality summary for easy aggregation.

        Returns a dict with source, rows, quality_score, per-dimension scores,
        and execution_time_ms. Useful for pd.concat() across multiple reports.

        Dimension scores mirror the components of ``quality_score``: each uses
        every sub-metric of its dimension, and a dimension that had nothing to
        assess (no numeric values, no date columns, ...) is None rather than a
        vacuous 100.
        """
        q = self._report.quality
        row: dict[str, _Any] = {
            "source": self._report.source,
            "rows": self._report.rows_processed,
            "quality_score": _r2(self._report.quality_score),
            "completeness": None,
            "consistency": None,
            "uniqueness": None,
            "accuracy": None,
            "timeliness": None,
            "validity": None,
            "precision": None,
            "execution_time_ms": self._report.scan_time_ms,
        }
        if q is not None:
            for name, score in q.dimension_scores().items():
                row[name] = _r2(score)
        return row

    def explain(self, dimension: str | None = None) -> str:
        """Explain each assessed quality dimension from its failing contributions.

        Lists failing contributions worst failing share first for every
        assessed dimension (or for ``dimension`` alone when given)::

            print(report.explain())
            print(report.explain("timeliness"))

        Works on live reports and on reports restored with :meth:`from_json`,
        :meth:`from_dict`, or :meth:`load`.

        Args:
            dimension: Optional ISO 25012 dimension name to restrict the output
                to one dimension.

        Raises:
            ValueError: ``dimension`` is not one of the seven known quality
                dimensions.
        """
        if dimension is not None and (
            not isinstance(dimension, str) or dimension not in _QUALITY_DIMENSIONS
        ):
            valid = ", ".join(_QUALITY_DIMENSIONS)
            raise ValueError(f"Unknown quality dimension {dimension!r}; expected one of: {valid}")
        q = self._report.quality
        if q is None:
            return f"No quality assessment ({self.quality_status})."
        scores = q.dimension_scores()
        if dimension is not None:
            score = scores.get(dimension)
            entries = q.contributions(dimension)
            if score is None and entries is None:
                return f"{dimension}: not assessed"
            targets = [(dimension, score)]
        else:
            targets = [
                (name, scores.get(name))
                for name in _QUALITY_DIMENSIONS
                if scores.get(name) is not None or q.contributions(name) is not None
            ]
            if not targets:
                return "No quality dimensions assessed."

        lines: list[str] = []
        for name, score in targets:
            rounded = _r2(score)
            header_score = f"{rounded:.1f}" if rounded is not None else "unscored"
            lines.append(f"{name}: {header_score}")
            entries = q.contributions(name)
            if entries is None:
                lines.append("  no contributions recorded")
                continue
            failing = [
                (index, entry)
                for index, entry in enumerate(entries)
                if entry.failing > 0 and entry.checked > 0
            ]
            if not failing:
                lines.append("  no failing contributions")
                continue
            failing.sort(
                key=lambda item: (
                    not item[1].scored,
                    -(item[1].failing / item[1].checked),
                    -item[1].failing,
                    item[0],
                )
            )
            for _, entry in failing:
                lines.append(f"  - {_format_contribution_explanation(entry)}")
        return "\n".join(lines)

    def save(self, path: str | _os.PathLike[str]) -> ProfileReport:
        """Save the report to a file.

        Supported formats (by extension):
            .json        — full report as JSON
            .csv         — column profiles as CSV (no extra dependencies)
            .parquet     — column profiles as Parquet (requires pyarrow)
            .html        — standalone HTML render (same as :meth:`to_html`)
            .md/.markdown — markdown table (same as :meth:`to_markdown`)

        Args:
            path: File path with one of the supported extensions.

        Returns:
            ``self`` for fluent chaining.
        """
        path = _normalize_pathlike(path)
        lower_path = path.lower()

        if lower_path.endswith(".json"):
            _atomic_write_text(path, self.to_json(), newline="\n")

        elif lower_path.endswith(".csv"):
            records = self._records()

            # Opening unconditionally matters for a zero-column report: save()
            # must either create the requested artifact or fail, never return
            # success while leaving no file behind.
            def write_csv(temp_path: str) -> None:
                with open(temp_path, "w", encoding="utf-8", newline="") as f:
                    if records:
                        writer = _csv.DictWriter(f, fieldnames=records[0].keys())
                        writer.writeheader()
                        writer.writerows(records)

            _atomic_write(path, write_csv)
        elif lower_path.endswith(".parquet"):
            table = self.to_arrow()
            import pyarrow.parquet as pq

            def write_parquet(temp_path: str) -> None:
                pq.write_table(table, temp_path)

            _atomic_write(path, write_parquet)

        elif lower_path.endswith(".html"):
            _atomic_write_text(path, self.to_html())

        elif lower_path.endswith((".md", ".markdown")):
            _atomic_write_text(path, self.to_markdown())
        else:
            raise ValueError(
                f"Unsupported format for '{path}'. "
                "Use .json, .csv, .parquet, .html, .md, or .markdown."
            )
        return self

    def to_html(self) -> str:
        """Return the embeddable HTML representation of the report.

        Identical to Jupyter's rich display (``_repr_html_``), exposed as a
        public method for saving an HTML fragment, embedding in CI summaries,
        or sharing outside a notebook.
        """
        return self._repr_html_()

    def to_markdown(self) -> str:
        """Render the report as a GitHub-flavored markdown table.

        Suitable for issue bodies, pull-request comments, Slack posts, or
        README snippets. Uses the same per-column summary as the HTML view.
        """

        def esc(value: object) -> str:
            return _one_line(value).replace("|", "\\|")

        qs = self.quality_score
        qs_str = f"{qs:.1f}%" if qs is not None else "N/A"
        lines = [
            f"**Source:** {esc(self.source)} | **Rows:** {self.rows:,} | "
            f"**Columns:** {self.columns} | **Quality:** {qs_str} | "
            f"**Time:** {self.execution_time_ms}ms",
            *([f"**Groups:** {esc(g)}"] if (g := _groups_summary(self.groups)) else []),
            *([f"**Note:** {esc(note)}"] if (note := self._value_checks_note()) else []),
            "",
            "| Column | Type | Count | Null % | Unique | Stats | Pattern |",
            "|---|---|---|---|---|---|---|",
        ]
        for col in self._report.column_profiles:
            if col.unique_count is None:
                unique_str = ""
            else:
                # Unknown provenance (None) must not look exact -- only an
                # explicit False drops the ~ prefix.
                prefix = "" if col.unique_count_is_approximate is False else "~"
                unique_str = f"{prefix}{col.unique_count:,}"
            row = [
                esc(col.name),
                esc(col.data_type),
                f"{col.total_count:,}",
                _pct_str(col.null_percentage),
                unique_str,
                esc(_stats_cell(col)),
                esc(_pattern_cell(col)),
            ]
            lines.append("| " + " | ".join(row) + " |")
        return "\n".join(lines)

    def to_llm_context(self, max_tokens: int = 1000, include_samples: bool = False) -> str:
        """Render a token-bounded, agent-oriented summary of the report.

        Answers "what is this dataset and what is wrong with it?" in a form an
        LLM can consume cheaply::

            report = dp.profile("orders.csv")
            print(report.to_llm_context())

        Emits structured signals only -- shape, provenance caveats, quality
        flags, schema, and detected pattern names. Raw cell values are redacted
        by default, and detected sensitive-pattern values are never echoed. No
        recommendations and no generative prose; interpretation is the caller's
        job.

        :param max_tokens: Approximate upper bound on the output, enforced by
            deterministic truncation with a ``... +N more`` tail. Tokens are
            estimated as ``ceil(len(text) / 4)``, not counted with a real
            tokenizer, so treat this as a budget rather than an exact size. The
            dataset header is always emitted even if it exceeds the budget.
        :param include_samples: When ``True``, include non-sensitive numeric
            extrema (column minima and maxima). Off by default because these
            are raw cell values. Extrema are emitted only for columns that
            pattern detection scanned and cleared. A column omits them when a
            sensitive pattern was detected, and *every* column omits them when
            the report carries no pattern evidence at all -- profiled without
            the ``"patterns"`` metric pack, or rebuilt from a payload whose
            ``patterns`` key was absent. Evidence survives ``save()``/``load()``,
            so a round-tripped report redacts exactly as the original did.
        :returns: A plain-text summary. Stable across runs for a given report.
        """
        return self._to_llm_context(
            source=self.source, max_tokens=max_tokens, include_samples=include_samples
        )

    def _to_llm_context(self, *, source: str, max_tokens: int, include_samples: bool) -> str:
        """Render with a caller-selected source label before budgeting the header."""
        qs = self.quality_score
        qs_str = f"{qs:.1f}/100" if qs is not None else "n/a"

        header = [
            f"dataset: {_one_line(source)} ({self.source_type})",
            f"rows: {self.rows:,} | columns: {self.columns} | quality: {qs_str}",
        ]
        groups_summary = _groups_summary(self.groups)
        if groups_summary is not None:
            header.append(f"groups: {groups_summary}")

        # Provenance caveats change how every number below should be read, so
        # they ride with the header rather than competing for section budget.
        if self.sampling_applied:
            ratio = self.sampling_ratio
            suffix = f" (ratio {ratio:.4g})" if ratio is not None else ""
            header.append(f"caveat: profile is based on a sample{suffix}")
        if self.truncation_reason:
            header.append(f"caveat: scan stopped early ({self.truncation_reason})")
        if self.low_sample_warning:
            header.append("caveat: low sample size, quality metrics are unreliable")
        note = self._value_checks_note()
        if note is not None:
            header.append(f"caveat: {note}")
        # "quality: n/a" reads as a skipped run whatever the reason was. A
        # computation that was asked for and broke is a caveat about the whole
        # report, not a missing number.
        #
        # The message comes from a loaded document, so it is untrusted text in a
        # line-oriented context: a newline in it would forge caveat lines of the
        # reader's own format. `_one_line` is what every other borrowed string
        # here goes through.
        if self.quality_status != "computed":
            error = self.quality_error
            detail = f": {_bounded(_one_line(error))}" if error else ""
            header.append(
                f"caveat: no quality assessment ({_one_line(self.quality_status)}{detail})"
            )

        header_text = "\n".join(header)
        budget = max_tokens - _estimate_tokens(header_text)
        if budget <= 0:
            return header_text

        cols = list(self._report.column_profiles)

        flag_items = [
            f"- {text}"
            for _, text in sorted(
                (f for col in cols for f in _column_flags(col)),
                key=lambda f: (-f[0], f[1]),  # severity desc, then name for stability
            )
        ]

        schema_items = []
        for col in cols:
            line = f"- {_one_line(col.name)}: {col.data_type}"
            if (
                include_samples
                and _may_expose_values(col)
                and col.min is not None
                and col.max is not None
            ):
                line += f" [{_one_line(col.min)} .. {_one_line(col.max)}]"
            vc_summary = _value_counts_summary(col)
            if vc_summary is not None:
                line += f" | value_counts: {vc_summary}"
            schema_items.append(line)

        pattern_items = []
        for col in cols:
            pattern = _pattern_cell(col)
            if pattern:
                pattern_items.append(f"- {_one_line(col.name)}: {pattern}")

        # Flags are the reason an agent asked; schema is context; patterns are a
        # bonus. Unused budget rolls forward, so a clean dataset spends its flag
        # allowance on schema instead of wasting it.
        sections: list[tuple[str, list[str], float]] = [
            (f"flags ({len(flag_items)}):", flag_items, 0.45),
            (f"schema ({len(schema_items)}):", schema_items, 0.40),
            ("patterns:", pattern_items, 0.15),
        ]

        body: list[str] = []
        remaining = budget
        for i, (title, items, share) in enumerate(sections):
            is_last = i == len(sections) - 1
            # A section's share caps how much it may take, but it may always
            # claim enough for one item -- otherwise a tight budget starves the
            # high-priority sections and spends everything on the last one.
            cap = remaining if is_last else max(0, int(budget * share))
            floor = _section_min_cost(title, items) + 1  # +1 for the separator
            allowance = min(remaining, max(cap, floor))
            lines, used = _fit_section(title, items, max(0, allowance - 1))
            if lines:
                body.extend(["", *lines])
                remaining -= used + 1
            elif items:
                # This section had something to say and no room to say it. Stop:
                # rendering a lower-priority section now would let a reader infer
                # that the omitted one was empty -- e.g. "patterns but no flags"
                # reads as a clean dataset.
                break

        return "\n".join([*header, *body])

    def compare(self, other: ProfileReport) -> dict[str, _Any]:
        """Compare this report (``a``) with ``other`` (``b``) and return the deltas.

        The result captures quality drift and schema differences between two
        profiles, such as a saved baseline and today's run. It is computed by
        the Rust ``ReportDelta``, so Rust and Python return the same document:

        - ``quality_score``: ``a``, ``b``, ``abs`` (``b - a`` in points) and
          ``rel_pct`` (``b - a`` as a percentage of ``a``), plus ``evidence``,
          the coverage behind each side's score.
        - ``dimensions``: the same shape for each ISO 25012 dimension
          (completeness, consistency, uniqueness, accuracy, timeliness,
          validity, precision), as :meth:`quality_summary` reports them.
        - ``columns``: per-column ``null_pct_a``, ``null_pct_b`` and
          ``null_pct_delta`` over the union of column names, this report's
          order first. Each entry also has ``data_type_a`` and
          ``data_type_b``, the inferred type (``"integer"``), ``None`` on a
          side that lacks the column or read no value for it that is not
          null, so two different names are what :meth:`check` reports as
          ``column_type_changed``; and ``native_type_a`` and
          ``native_type_b``, the type the source declared (see
          :attr:`ColumnProfile.native_type`), ``None`` where it declared none.
          ``fingerprint_changed`` is a boolean when both sides record a
          fingerprint under the same ``metric_semantics.column_fingerprint``
          definition, and ``None`` otherwise. It detects accidental value
          changes, including changes in multiplicity, and ignores row order
          and equivalent decimal scales. A producer can evade it with crafted rows.
          ``statistics`` maps each recorded column statistic (in order:
          ``null_count``, ``unique_count``, ``min``, ``max``, ``mean``,
          ``std_dev``; entries absent on both sides are omitted) to
          ``{"a", "b", "delta", "rel_pct", "evidence"}``. ``null_count`` and
          ``unique_count`` are integers with a signed integer ``delta``;
          ``unique_count`` also carries ``approximate`` (``{"a", "b"}`` from
          ``unique_count_is_approximate``). ``min`` and ``max`` round to 4
          decimals (settled near ``4e11`` so a live report and its reloaded
          JSON agree) and include ``exact`` (``{"a", "b"}`` canonical decimal
          strings) when at least one side recorded it, computing ``delta`` from
          the exact decimal difference when both sides have exact strings.
          A change in the Arrow struct parent-null definition leaves the
          affected null-count, null-percentage, distinct-count and fingerprint changes
          unavailable, along with overall and completeness score changes.
          ``mean`` and ``std_dev`` round to 4 decimals with at most 12
          significant digits.
        - ``schema``: column names ``added`` / ``removed`` / ``common``.
        - ``groups``: only when either side was profiled with ``group_by``.
          ``columns`` and ``state`` of each side, the group keys ``added`` and
          ``removed``, and ``common``, whose entries have ``key``, ``rows``
          (``a`` and ``b``) and ``columns`` as above. ``not_observed`` lists,
          under the side that did not see them, the groups a partial scan, an
          exceeded limit or withheld keys may hide.
        - ``metric_semantics``: each side's :attr:`metric_semantics` and
          ``comparable``: ``True`` when both record every definition this
          build knows, with the same values, and ``None`` when either side
          does not, which includes every report written before 0.12. Only
          ``True`` means a difference in a measurement, such as a text
          length, is a difference in the data.
        - ``configuration``: the recorded settings that move a score on
          unchanged data, ``score_weights``, ``semantic_hints`` (the
          columns named by ``positive_columns``, ``identifier_columns``,
          ``temporal_columns`` and ``temporal_pairs``), ``pattern_locale``
          (see :attr:`analysis_settings`), ``timeliness_clock`` (the
          ``clock`` in ``quality.timeliness``), ``columns`` (each side's
          ``columns=`` selection, see :attr:`analysis_settings`; ``same``
          ignores the order a list gives), ``metric_packs`` (the packs
          each side computed, see :attr:`analysis_settings`),
          ``temporal_pairs`` (the pairs each side declared, see
          :attr:`analysis_settings`; ``same`` compares the pairs, not the
          order or repetition of a list), ``duplicate_rows_exact_limit``
          (from ``quality.metrics.uniqueness.duplicate_rows_exact_limit``) and
          ``row_ignore_columns`` (when either side ignored columns in whole-row
          measures).
          Each has ``a``, ``b`` and ``same``: ``True`` when both sides recorded
          it and agree, ``False`` when they differ, ``None`` when either did
          not record it (weights on a summary saved before 0.12, hints
          before 0.10, the locale and the selection before 0.13, the clock,
          the packs, the pairs and the duplicate-row limit before 0.14, the
          clock and the duplicate-row limit also without the matching quality
          assessment). Two rolling clocks read on different days differ.
          When either side configured exact distinct limits, this block also
          includes ``unique_count_exact_limits`` with the explicit limits by
          column. Exact distinct counts remain comparable across limit
          changes.
          A score that moved under a different setting may not reflect a change
          in the data.
        - ``reports``: ``a`` and ``b``, each with its ``id`` and
          ``timestamp`` (``None`` for a flat summary), ``source``,
          ``rows_processed``, the scan's ``evidence``, ``generator`` (the
          build that wrote it, see :attr:`generator`) and ``source_identity``
          (see :attr:`source_identity`), each ``None`` where the side did not
          record it; and ``same_build``, which reads the builds in order and
          stops at the first answer: ``None`` when either side recorded no
          build, ``False`` when the versions differ, ``None`` when either
          side recorded no commit, ``False`` when the commits differ,
          ``None`` when either side recorded no dirty flag, then ``True``
          when both are clean, ``False`` when one is dirty, and ``None``
          when both are dirty builds of one commit. A known difference gives
          ``False`` even when a later field is missing. A change
          between two builds can come from a definition that changed between
          them.

        Every change is ``b - a``: a positive score change is an improvement,
        a positive ``null_pct_delta`` is more nulls. Numbers are compared at
        their serialized precision (2 decimals for scores and percentages, 4
        decimals settled for ``min``/``max``, 4 decimals / 12 significant
        digits for ``mean``/``std_dev``, exact integers for counts). A number
        either side lacks leaves the change ``None``, and so does ``rel_pct``
        when ``a`` is 0. On ``min``/``max`` with ``exact`` on both sides,
        ``rel_pct`` uses the exact values, so an ``a`` displayed as 0 but not
        zero still has one.

        Each ``evidence`` is ``{"coverage": "complete"}``, or
        ``{"coverage": "incomplete", "reason": ...}`` with the reason
        ``check()`` uses: ``truncated``, ``sampled``, ``records_skipped``,
        ``quality_sampled`` or ``coverage_unrecorded``. A change between an
        exact and a sampled side can be a sampling difference.

        The shape is stable: later releases may add keys, but do not remove
        or rename them. Either report may be loaded from a flat ``to_dict()``
        summary, including one saved before 0.12.

        Raises:
            TypeError: ``other`` is not a :class:`ProfileReport`.
        """
        if not isinstance(other, ProfileReport):
            raise TypeError(
                f"other must be a dataprof ProfileReport, got {type(other).__name__}; "
                "profile the data first, or load a saved report with ProfileReport.load(path)"
            )
        return _json.loads(_report_delta_json(self._delta_input(), other._delta_input()))

    def _delta_input(self) -> _RustProfileReport | _FlatSummary | str:
        # A flat summary never becomes a native report (it lacks the
        # provenance one records), so it crosses as the decoded summary itself.
        if self._native_report is not None:
            return self._native_report
        if self._flat_summary is not None:
            return self._flat_summary
        summary = self._legacy_summary()
        if self._schema_version == 0:
            # The export names the current schema version, but a summary from
            # before 0.10 recorded no hints: without the version the delta
            # reads them as unrecorded rather than as "none given".
            del summary["schema_version"]
        return _json.dumps(summary)

    @classmethod
    def from_dict(cls, data: dict[str, _Any]) -> ProfileReport:
        """Rebuild a read-only report from a canonical document or :meth:`to_dict` summary.

        The reconstructed report uses the same read-only accessors as a live
        report, reading saved values rather than the native engine. All export methods
        (``to_json``, ``to_markdown``, ``to_dataframe``, ``describe``,
        ``quality_summary``, mapping access, …) work as usual. Useful for
        reloading a report saved yesterday without re-profiling the data.

        Compatibility: the document's ``schema_version`` (see
        ``dataprof.REPORT_SCHEMA_VERSION``) is checked first. Documents
        without the field are legacy pre-0.10 reports and load through a
        compatibility path; unknown additive fields from newer writers are
        ignored; a document with a newer schema version is rejected outright
        rather than partially decoded.

        Raises:
            ValueError: if ``data`` is not a mapping produced by ``to_dict()``,
                or was written with a newer report schema than this dataprof
                can read.
        """
        if not isinstance(data, dict):
            raise ValueError(
                "from_dict() expects a mapping produced by ProfileReport.to_dict() "
                "(with 'source', 'columns', and 'execution' keys)."
            )
        # Check the schema version before any structural decoding: an
        # incompatible document must fail explicitly, never load partially.
        # An explicit null is not the same as a missing field: only documents
        # written before versioning existed may omit it.
        if "schema_version" in data:
            version = data["schema_version"]
            if isinstance(version, bool) or not isinstance(version, int) or version < 0:
                raise ValueError(
                    f"from_dict(): 'schema_version' must be an integer, got {version!r}."
                )
            if version > REPORT_SCHEMA_VERSION:
                raise ValueError(
                    f"This report uses schema version {version}, but this dataprof "
                    f"reads up to version {REPORT_SCHEMA_VERSION}. Upgrade dataprof "
                    "to load it."
                )
        # A complete flat signature wins: the v1 additive-field policy lets a
        # summary carry unknown keys, including ones the canonical layout uses.
        flat = {"source", "columns", "execution"} <= data.keys()
        if not flat and ("data_source" in data or "column_profiles" in data):
            return cls(_RustProfileReport.from_json(_json.dumps(data)))
        summary = _FlatSummary.from_dict(data)
        return cls(_view_from_flat_summary(summary))

    @classmethod
    def from_json(cls, text: str) -> ProfileReport:
        """Rebuild a read-only ProfileReport from JSON produced by :meth:`to_json`.

        See :meth:`from_dict` for the reconstruction semantics.

        Raises:
            ValueError: if ``text`` is not valid JSON from ``to_json()``.
        """
        try:
            data = _json.loads(text)
        except _json.JSONDecodeError as exc:
            raise ValueError(f"from_json() received invalid JSON: {exc}") from exc
        return cls.from_dict(data)

    @classmethod
    def load(cls, path: str | _os.PathLike[str]) -> ProfileReport:
        """Reload a report previously written with :meth:`save`.

        This is the path-based counterpart to :meth:`from_json` (which takes a
        JSON *string*) and :meth:`from_dict` (which takes a *dict*)::

            before.save("before.json")
            loaded = dp.ProfileReport.load("before.json")

        Only ``.json`` files carry a full report and can be reloaded. The
        ``.csv`` / ``.parquet`` outputs of :meth:`save` store only column
        profiles, not the full report, so they cannot round-trip.

        Args:
            path: Path to a ``.json`` file produced by ``save()``.

        Raises:
            ValueError: if the file is ``.csv`` / ``.parquet`` (profiles only)
                or has an unsupported extension.
            FileNotFoundError: if the file does not exist.
        """
        path = _normalize_pathlike(path)
        lower_path = path.lower()
        if lower_path.endswith(".json"):
            with open(path, encoding="utf-8") as f:
                return cls.from_json(f.read())
        if lower_path.endswith((".csv", ".parquet")):
            raise ValueError(
                f"Cannot reload a full report from '{path}': .csv/.parquet store "
                "only column profiles. Save and load with .json to round-trip a report."
            )
        raise ValueError("Unsupported format. Use .json (produced by save()).")

    def __repr__(self) -> str:
        qs = self.quality_score
        qs_str = f"{qs:.1f}%" if qs is not None else "N/A"
        lines = [
            f"ProfileReport(source='{self.source}', "
            f"rows={self.rows:,}, columns={self.columns}, "
            f"time={self.execution_time_ms}ms, quality={qs_str})"
        ]
        note = self._value_checks_note()
        if note is not None:
            lines.append(f"Note: {note}")
        groups_summary = _groups_summary(self.groups)
        if groups_summary is not None:
            lines.append(f"Groups: {groups_summary}")

        cols = list(self._report.column_profiles)
        show = cols[: self._MAX_REPR_COLUMNS]
        if show:
            lines.append("Columns:")
        for col in show:
            parts = [f"  {col.name:<20s} {col.data_type:<10s}"]
            parts.append(f"{_pct_str(col.null_percentage):>6} null")
            if col.unique_count is not None:
                # Unknown provenance (None, e.g. an older deserialized report)
                # must not render as exact -- only an explicit False drops the ~.
                approx = "" if col.unique_count_is_approximate is False else "~"
                parts.append(f"{approx}{col.unique_count:,} unique")
            if col.mean is not None:
                parts.append(f"mean={_rstat(col.mean)}")
                if col.std_dev is not None:
                    parts.append(f"std={_rstat(col.std_dev)}")
            elif col.true_count is not None:
                pct = _r2(col.true_ratio * 100) if col.true_ratio is not None else 0
                parts.append(f"true={col.true_count}({pct:.0f}%)")
            elif col.avg_length is not None:
                parts.append(f"avg_len={_r4(col.avg_length)}")
            best = _dominant_pattern(col)
            if best is not None:
                parts.append(f"{best.name}({_r2(best.match_percentage):.0f}%)")
            lines.append("   ".join(parts))

        remaining = len(cols) - len(show)
        if remaining > 0:
            lines.append(f"  ...and {remaining} more columns")
        return "\n".join(lines)

    def _repr_html_(self) -> str:
        """Rich HTML representation for Jupyter notebooks."""
        qs = self.quality_score
        if qs is not None:
            if qs >= 90:
                badge_color = "#22c55e"
            elif qs >= 70:
                badge_color = "#eab308"
            else:
                badge_color = "#ef4444"
            qs_html = (
                f'<span style="background:{badge_color};color:#fff;'
                f'padding:2px 8px;border-radius:4px;font-weight:bold">'
                f"{qs:.1f}%</span>"
            )
        else:
            qs_html = "N/A"
        note = self._value_checks_note()
        note_html = f"<p><i>Note: {_html.escape(note)}</i></p>" if note is not None else ""
        groups_summary = _groups_summary(self.groups)
        groups_html = (
            f"<p><b>Groups:</b> {_html.escape(groups_summary)}</p>"
            if groups_summary is not None
            else ""
        )

        col_rows = ""
        for i, col in enumerate(self._report.column_profiles):
            bg = "#f9fafb" if i % 2 else "#ffffff"
            stats = _stats_cell(col)
            vc_summary = _value_counts_summary(col)
            if vc_summary is not None:
                vc_part = f"value_counts={vc_summary}"
                stats = f"{stats}, {vc_part}" if stats else vc_part
            pattern = _html.escape(_pattern_cell(col))
            if col.unique_count is None:
                unique_str = ""
            else:
                # Unknown provenance (None) must not look exact -- only an
                # explicit False drops the ~ prefix.
                prefix = "" if col.unique_count_is_approximate is False else "~"
                unique_str = f"{prefix}{col.unique_count:,}"

            col_rows += (
                f'<tr style="background:{bg}">'
                f"<td><code>{_html.escape(col.name)}</code></td>"
                f"<td>{_html.escape(col.data_type)}</td>"
                f"<td style='text-align:right'>{col.total_count:,}</td>"
                f"<td style='text-align:right'>{_pct_str(col.null_percentage)}</td>"
                f"<td style='text-align:right'>{unique_str}</td>"
                f"<td>{_html.escape(stats)}</td>"
                f"<td>{pattern}</td>"
                f"</tr>"
            )
        return (
            "<div style='font-family:sans-serif;max-width:100%;overflow-x:auto'>"
            "<h3>ProfileReport</h3>"
            f"<p><b>Source:</b> {_html.escape(self.source)} | "
            f"<b>Rows:</b> {self.rows:,} | "
            f"<b>Columns:</b> {self.columns} | "
            f"<b>Quality:</b> {qs_html} | "
            f"<b>Time:</b> {self.execution_time_ms}ms</p>"
            f"{groups_html}"
            f"{note_html}"
            "<table style='border-collapse:collapse;width:100%'>"
            "<tr style='border-bottom:2px solid #e5e7eb'>"
            "<th style='text-align:left;padding:4px 8px'>Column</th>"
            "<th style='text-align:left;padding:4px 8px'>Type</th>"
            "<th style='text-align:right;padding:4px 8px'>Count</th>"
            "<th style='text-align:right;padding:4px 8px'>Null %</th>"
            "<th style='text-align:right;padding:4px 8px'>Unique</th>"
            "<th style='text-align:left;padding:4px 8px'>Stats</th>"
            "<th style='text-align:left;padding:4px 8px'>Pattern</th>"
            "</tr>"
            f"{col_rows}</table></div>"
        )


# Preserve the public import path for introspection and pickled API objects.
ProfileReport.__module__ = "dataprof"
