"""Declarative quality gates over a :class:`~dataprof.ProfileReport`.

The gate is evaluated by ``dataprof_runtime::quality_gate`` in Rust. This
module validates the keywords, names their errors the way Python callers expect,
and turns the Rust result document into the classes below. The shared fixture in
``tests/fixtures/quality_gate_parity.json`` asserts that document from both
languages.

Nothing here exits the process, prints, or mutates the report: what to do with
a failing gate is the caller's decision.
"""

from __future__ import annotations as _annotations

import json as _json
import math as _math
from collections.abc import (
    Iterable as _Iterable,
    Iterator as _Iterator,
    Mapping as _Mapping,
    Sequence as _Sequence,
)
from dataclasses import dataclass as _dataclass, field as _field
from fractions import Fraction as _Fraction
from typing import TYPE_CHECKING, Any as _Any, Literal as _Literal

from ._dataprof import __version__ as _version, finding_codes as _finding_codes
from ._report_schema import (
    _DATA_TYPES,
    _QUALITY_DIMENSIONS,
    GATE_RESULT_SCHEMA_VERSION as _SCHEMA_VERSION,
)

if TYPE_CHECKING:  # pragma: no cover - import cycle only matters to type checkers
    from ._dataprof import ProfileReport as _RustProfileReport

#: Scores and null percentages live on a 0..=100 scale, and so do the
#: thresholds compared against them.
_PERCENTAGE_MAX = 100.0

#: What the requirements in a policy are statements about.
_SCOPES = ("full_source", "observed")
#: How the timeliness clocks of a baseline and a report may differ (#1024).
_TIMELINESS_CLOCKS = ("fixed", "rolling")
#: Valid three-valued verdicts produced by a quality gate.
_VERDICTS = ("pass", "fail", "inconclusive")

_UniqueColumns = _Sequence[str | _Sequence[str]]


class _PolicyFieldError(ValueError):
    """A policy validation error identifying the invalid configuration key."""

    def __init__(self, key: str, message: str) -> None:
        super().__init__(message)
        self.key = key


@_dataclass(frozen=True)
class QualityCheck:
    """One requirement and what the report said about it.

    ``observed`` and ``expected`` carry measured values and thresholds.
    """

    #: Stable identifier for the requirement, e.g. ``"max_null_percentage"``.
    code: str
    #: The constraint applied: ``{"comparison": ..., "value": ...}``, or
    #: ``{"comparison": "analyzed"}`` when no number is compared.
    expected: dict[str, _Any]
    #: What the requirement is a statement about.
    scope: str
    #: Whether the data behind ``observed`` covers the whole source.
    evidence: dict[str, _Any]
    #: The outcome of evaluating the rule, including whether it applied.
    status: _Literal["passed", "failed", "not_evaluated", "not_applicable"]
    #: A fixed sentence naming the outcome.
    message: str
    #: The column the requirement concerns, when it concerns one.
    column: str | None = None
    #: The quality dimension the requirement concerns, when it concerns one.
    dimension: str | None = None
    #: The value read from the report, ``None`` when nothing was read.
    observed: float | int | str | None = None
    #: Why the check was not evaluated, when it was not.
    reason: dict[str, _Any] | None = None
    #: Where the whole-source value lies, when ``observed`` came from a
    #: retained sample and the report bounds it: ``lower``, ``upper`` and
    #: ``confidence_level``. A ``full_source`` requirement is decided on this
    #: interval rather than on ``observed``.
    bounds: dict[str, _Any] | None = None
    #: The baseline's side of a rule about change: its ``observed`` value,
    #: its ``evidence``, and ``change``, this check's ``observed`` minus the
    #: baseline's: in points, or for ``max_distinct_drop`` and the row count
    #: rules in percent of the baseline's count. A ``full_source`` score drop
    #: rule decided on a sampled baseline score adds ``bounds``, the
    #: baseline's interval. ``None`` on every other rule.
    baseline: dict[str, _Any] | None = None
    #: The findings code a ``forbid_finding`` check concerns. ``None`` on
    #: every other rule.
    finding: str | None = None
    #: The findings a ``forbid_finding`` check found, as
    #: :meth:`ProfileReport.findings` documents them: ``code``,
    #: ``severity``, ``column`` when there is one, ``evidence`` and
    #: ``summary``. Empty when there are none and on every other rule.
    findings: tuple[dict[str, _Any], ...] = ()
    #: Ordered columns and, on failure, evidence of repeated tuples.
    key: dict[str, _Any] | None = None

    @property
    def is_violation(self) -> bool:
        """True when the check was evaluated and violated."""
        return self.status == "failed"

    def to_dict(self) -> dict[str, _Any]:
        """The check as a JSON-ready document."""
        document: dict[str, _Any] = {"code": self.code}
        if self.column is not None:
            document["column"] = self.column
        if self.dimension is not None:
            document["dimension"] = self.dimension
        if self.finding is not None:
            document["finding"] = self.finding
        document["expected"] = dict(self.expected)
        if self.observed is not None:
            document["observed"] = self.observed
        document["scope"] = self.scope
        document["evidence"] = dict(self.evidence)
        if self.bounds is not None:
            document["bounds"] = dict(self.bounds)
        if self.baseline is not None:
            document["baseline"] = dict(self.baseline)
        if self.findings:
            document["findings"] = [dict(finding) for finding in self.findings]
        if self.key is not None:
            document["key"] = dict(self.key)
        document["status"] = self.status
        if self.reason is not None:
            document.update(self.reason)
        document["message"] = self.message
        return document


@_dataclass(frozen=True)
class QualityGateResult:
    """The structured result of evaluating a policy against a report.

    The verdict is three-valued, because a decision and the evidence behind it
    are separate facts:

    ``"fail"``
        At least one requirement was conclusively violated.
    ``"inconclusive"``
        Nothing was violated, and at least one requirement could not be
        evaluated — a metric was not analyzed, a column was not profiled, or
        the evidence does not reach as far as the requirement does.
    ``"pass"``
        Every applicable requirement was evaluated and met.

    ``"fail"`` wins over ``"inconclusive"``: a witnessed violation is a
    decision.
    """

    verdict: str
    scope: str
    evidence: dict[str, _Any]
    checks: tuple[QualityCheck, ...] = _field(default_factory=tuple)
    #: When the policy was evaluated against a baseline: ``reports``, with the
    #: baseline as ``a`` and this report as ``b``, ``schema``, the columns
    #: ``added``, ``removed`` and ``common``, ``diagnostics``, the schema
    #: changes from the baseline, which never move the verdict, and
    #: ``timeliness_clock``, the clock rule the score rules read. ``None``
    #: otherwise.
    baseline: dict[str, _Any] | None = None
    #: The build that wrote the report evaluated (:attr:`ProfileReport.generator`),
    #: which computed the metrics the verdict reads. ``None`` when the report
    #: did not record one; the build evaluating the policy can be another.
    generator: dict[str, _Any] | None = None
    #: The caller's version of the source the report describes
    #: (:attr:`ProfileReport.source_identity`), ``None`` when none was recorded.
    source_identity: dict[str, _Any] | None = None
    #: True when a missing baseline was explicitly allowed and none was used.
    baseline_missing: bool = False
    #: Version of the result document (``dataprof.GATE_RESULT_SCHEMA_VERSION``).
    schema_version: int = _SCHEMA_VERSION

    @property
    def passed(self) -> bool:
        """True only for ``verdict == "pass"``.

        An inconclusive result is not a pass: reading it as one is the mistake
        this API exists to prevent. Read :attr:`verdict` to tell "violated"
        from "could not tell".
        """
        return self.verdict == "pass"

    @property
    def violations(self) -> list[QualityCheck]:
        """The checks that were evaluated and violated."""
        return [check for check in self.checks if check.is_violation]

    @property
    def unevaluated(self) -> list[QualityCheck]:
        """The checks that could not be evaluated."""
        return [check for check in self.checks if check.status == "not_evaluated"]

    def __bool__(self) -> bool:
        return self.passed

    def __iter__(self) -> _Iterator[QualityCheck]:
        return iter(self.checks)

    def to_dict(self) -> dict[str, _Any]:
        """The result as a JSON-ready document, as the Rust layer writes it."""
        document: dict[str, _Any] = {
            "schema_version": self.schema_version,
            "verdict": self.verdict,
            "scope": self.scope,
            "evidence": dict(self.evidence),
            "checks": [check.to_dict() for check in self.checks],
        }
        if self.baseline is not None:
            document["baseline"] = dict(self.baseline)
        if self.baseline_missing:
            document["baseline_missing"] = True
        document["generator"] = None if self.generator is None else dict(self.generator)
        if self.source_identity is None:
            document["source_identity"] = None
        else:
            copied_identity = dict(self.source_identity)
            if "http" in copied_identity and isinstance(copied_identity["http"], dict):
                copied_identity["http"] = dict(copied_identity["http"])
            document["source_identity"] = copied_identity
        return document

    def to_json(self, indent: int = 2) -> str:
        """The result as a JSON string."""
        return _json.dumps(self.to_dict(), indent=indent)

    def __str__(self) -> str:
        """The short summary ``python -m dataprof.check`` prints."""
        return "\n".join(_summary_lines(self, version=_version))


def combine_verdicts(results: _Iterable[QualityGateResult]) -> str:
    """Combine verdicts from one or more quality-gate results.

    Applies the same precedence a single :class:`QualityGateResult` applies
    across its checks:

    * ``"fail"`` if any result failed;
    * otherwise ``"inconclusive"`` if any result was inconclusive;
    * otherwise ``"pass"``.

    Args:
        results: Non-empty iterable of :class:`QualityGateResult` objects.

    Returns:
        ``"pass"``, ``"fail"``, or ``"inconclusive"``.

    Raises:
        TypeError: If ``results`` is a single :class:`QualityGateResult` or
            contains an item that is not a :class:`QualityGateResult`.
        ValueError: If ``results`` is empty or any result carries an unknown
            verdict string.
    """
    if isinstance(results, (QualityGateResult, str, bytes, bytearray)):
        raise TypeError(
            "combine_verdicts() expects an iterable of QualityGateResult objects, "
            f"got {type(results).__name__}"
        )
    seen = False
    combined = "pass"
    for item in results:
        if not isinstance(item, QualityGateResult):
            raise TypeError(
                "combine_verdicts() items must be QualityGateResult objects, "
                f"got {type(item).__name__}"
            )
        if item.verdict not in _VERDICTS:
            raise ValueError(f"unknown verdict {item.verdict!r}; expected one of {_VERDICTS}")
        seen = True
        if item.verdict == "fail":
            combined = "fail"
        elif item.verdict == "inconclusive" and combined != "fail":
            combined = "inconclusive"
    if not seen:
        raise ValueError("combine_verdicts() requires at least one QualityGateResult")
    return combined


combine_verdicts.__module__ = "dataprof"


def _check_summary(check: QualityCheck) -> str:
    subject = next(
        (s for s in (check.column, check.dimension, check.finding) if s is not None), None
    )
    if check.key is not None:
        subject = ", ".join(repr(column) for column in check.key["columns"])
    label = f" [{subject}]" if subject is not None else ""
    line = f"{check.status}: {check.code}{label}: {check.message}"
    repeats = check.key.get("repeats") if check.key is not None else None
    if repeats is not None:
        qualifier = (
            "at least "
            if not repeats["is_exact"] or check.evidence["coverage"] != "complete"
            else ""
        )
        rows = check.observed
        keys = repeats["distinct_repeated_keys"]
        line += (
            f" ({qualifier}{rows} repeated row{'s' if rows != 1 else ''}, "
            f"{qualifier}{keys} distinct repeated key{'s' if keys != 1 else ''})"
        )
        if samples := repeats["sample_repeated_keys"]:
            line += f". Sample repeated keys: {_json.dumps(samples)}"
    return line


def _summary_lines(
    result: QualityGateResult, *, version: str, baseline_path: object = None
) -> list[str]:
    """The lines of the short summary: verdict, counts, then what did not pass.

    The command line prints these to stderr and ``str(result)`` joins them.
    ``baseline_path`` adds the line naming the baseline file, which only the
    command line knows.
    """
    lines = [
        f"dataprof {version}: "
        f"{result.verdict}: {len(result.checks)} checks, "
        f"{len(result.violations)} violations, {len(result.unevaluated)} unevaluated "
        f"(scope: {result.scope})"
    ]
    if result.baseline_missing:
        lines.append("  baseline: none (missing baseline allowed)")
    elif baseline_path is not None:
        lines.append(f"  baseline: {baseline_path}")
    for check in result.checks:
        if check.status != "passed":
            lines.append(f"  {_check_summary(check)}")
    # Schema changes from the baseline never move the verdict, so a pass can
    # carry them; without these lines only --json would show them.
    for diagnostic in (result.baseline or {}).get("diagnostics", []):
        detail = ""
        if "data_type" in diagnostic:
            types = diagnostic["data_type"]
            detail += f" (baseline {types['a']}, report {types['b']})"
        if "reason" in diagnostic:
            detail += f" ({diagnostic['reason']}: {diagnostic['setting']})"
        lines.append(
            f"  diagnostic: {diagnostic['code']} [{diagnostic['column']}]: "
            f"{diagnostic['message']}{detail}"
        )
    return lines


def _real_number(value: _Any) -> float:
    """The value as a float, or NaN when it is not a real number.

    Text is refused even when it spells a number: the Rust layer takes an
    ``f64``, and a quoted threshold in a policy file is more likely a mistake
    than an intent. ``bool`` is refused because ``True`` is not a threshold.
    Every other real number converts, numpy scalars and ``Decimal`` included,
    and one too large for a float is refused rather than raising
    ``OverflowError`` past a caller that catches ``ValueError``.
    """
    if isinstance(value, (bool, str, bytes, bytearray)):
        return float("nan")
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return float("nan")


def _percentage(
    code: str,
    subject: str | None,
    value: _Any,
    *,
    policy_key: str | None = None,
) -> float:
    """Accept a 0..=100 threshold, rejecting anything else by name.

    An unsatisfiable threshold is a configuration mistake, and reporting it as
    a failed gate would blame the data for it.
    """
    number = _real_number(value)
    if number != number or not 0.0 <= number <= _PERCENTAGE_MAX:
        named = f" for `{subject}`" if subject else ""
        raise _PolicyFieldError(
            policy_key or code,
            f"{code} threshold{named} must be a percentage between 0 and "
            f"{_PERCENTAGE_MAX:g}, got {value!r}",
        )
    return number


def _growth_percentage(code: str, value: _Any) -> float:
    """Accept a growth threshold: a percentage of at least 0, with no upper
    end, since a count can more than double."""
    number = _real_number(value)
    if number != number or number == float("inf") or number < 0.0:
        raise _PolicyFieldError(
            code, f"{code} threshold must be a percentage of at least 0, got {value!r}"
        )
    return number


#: The largest age in days the Rust gate accepts (`u32`).
_DAYS_MAX = (1 << 32) - 1


def _days(code: str, value: _Any, subject: str | None = None) -> int:
    """Accept an age in whole days the Rust gate can take."""
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _DAYS_MAX:
        named = f" for `{subject}`" if subject else ""
        raise _PolicyFieldError(
            code,
            f"{code}{named} must be a whole number of days between 0 and "
            f"{_DAYS_MAX}, got {value!r}",
        )
    return value


def _date_columns(code: str, value: _Any) -> dict[str, int]:
    """Accept a mapping of date column names to whole days.

    The null rules read "*" as every column; the date rules name their date
    columns, so "*" would only match a column of that name and leave the rule
    unevaluated.
    """
    if value is not None and not isinstance(value, _Mapping):
        raise _PolicyFieldError(code, f"{code} must map column names to days, got {value!r}")
    if "*" in (value or {}):
        raise _PolicyFieldError(code, f"{code} names date columns; it has no '*' form")
    return {str(column): _days(code, days, str(column)) for column, days in (value or {}).items()}


def _value_bound(code: str, value: _Any, subject: str) -> float:
    """Accept any finite real number as a column value bound."""
    number = _real_number(value)
    if not _math.isfinite(number):
        raise _PolicyFieldError(
            code,
            f"{code} threshold for `{subject}` must be a finite number, got {value!r}",
        )
    if not _float_bound_is_exact(value, number):
        raise _PolicyFieldError(
            code,
            f"{code} threshold for `{subject}` is {value!r}, which the gate compares as its "
            f"shortest decimal form {number!r}; give a bound equal to that form",
        )
    return 0.0 if number == 0.0 else number


def _float_bound_is_exact(value: _Any, number: float) -> bool:
    """Whether the bound the gate compares, ``repr(number)``, is ``value``.

    The gate compares exact integer and decimal extremes against the shortest
    decimal form of the float it receives, so ``Decimal("0.10")`` and ``0.1``
    are the same bound. An integer or decimal that form does not spell, such
    as ``2**53 + 1``, ``2**60`` or a decimal with more digits than a float
    keeps, would be compared as a different number, so it is refused rather
    than rounded. A whole float is refused on the same terms as Rust's
    ``validate``: ``2.0**60`` is exactly 2**60 but prints as
    ``1.152921504606847e+18``. Anything that is not a rational number (a numpy
    float32, say) has no exact form to compare and is kept.
    """
    shown = _Fraction(repr(number))
    if float(number).is_integer() and abs(number) < 2.0**127 and int(number) != shown:
        return False
    if isinstance(value, float):
        return True
    try:
        exact = _Fraction(value)
    except (TypeError, ValueError):
        return True
    return exact == shown


def _value_bounds(code: str, value: _Any) -> dict[str, float]:
    """Accept a mapping of numeric column names to finite value bounds."""
    if value is not None and not isinstance(value, _Mapping):
        raise _PolicyFieldError(
            code, f"{code} must map column names to finite numbers, got {value!r}"
        )
    if "*" in (value or {}):
        raise _PolicyFieldError(code, f"{code} names numeric columns; it has no '*' form")
    return {
        str(column): _value_bound(code, bound, str(column))
        for column, bound in (value or {}).items()
    }


def _invalid_percentages(value: _Any) -> dict[str, float]:
    """Accept a mapping of column names to 0..=100 invalid-value percentages."""
    if value is not None and not isinstance(value, _Mapping):
        raise _PolicyFieldError(
            "max_invalid_percentage",
            f"max_invalid_percentage must map column names to percentages, got {value!r}",
        )
    if "*" in (value or {}):
        raise _PolicyFieldError(
            "max_invalid_percentage",
            "max_invalid_percentage names columns; it has no '*' form",
        )
    result: dict[str, float] = {}
    for column, limit in (value or {}).items():
        if not isinstance(column, str):
            raise _PolicyFieldError(
                "max_invalid_percentage",
                f"max_invalid_percentage column names must be strings, got {column!r}",
            )
        result[column] = _percentage("max_invalid_percentage", column, limit)
    return result


def _invalid_counts(value: _Any) -> dict[str, int]:
    """Accept a mapping of column names to whole-number invalid-value counts."""
    if value is not None and not isinstance(value, _Mapping):
        raise _PolicyFieldError(
            "max_invalid_count",
            f"max_invalid_count must map column names to counts, got {value!r}",
        )
    if "*" in (value or {}):
        raise _PolicyFieldError(
            "max_invalid_count",
            "max_invalid_count names columns; it has no '*' form",
        )
    result: dict[str, int] = {}
    for column, limit in (value or {}).items():
        if not isinstance(column, str):
            raise _PolicyFieldError(
                "max_invalid_count",
                f"max_invalid_count column names must be strings, got {column!r}",
            )
        result[column] = _count("max_invalid_count", limit, column)
    return result


def _column_types(value: _Any) -> dict[str, str]:
    """Accept a mapping of column names to DataType::name() spellings."""
    if value is not None and not isinstance(value, _Mapping):
        raise _PolicyFieldError(
            "column_types",
            f"column_types must map column names to type names, got {value!r}",
        )
    if "*" in (value or {}):
        raise _PolicyFieldError("column_types", "column_types names columns; it has no '*' form")
    result: dict[str, str] = {}
    valid = ", ".join(_DATA_TYPES)
    for column, type_name in (value or {}).items():
        if not isinstance(column, str):
            raise _PolicyFieldError(
                "column_types",
                f"column_types column names must be strings, got {column!r}",
            )
        if not isinstance(type_name, str) or type_name not in _DATA_TYPES:
            raise _PolicyFieldError(
                "column_types",
                f"column_types for `{column}`: unknown type {type_name!r}. Valid: {valid}",
            )
        result[column] = type_name
    return result


#: The largest count the Rust gate accepts (`usize` on the 64-bit wheels).
_COUNT_MAX = (1 << 64) - 1


def _count(code: str, value: _Any, subject: str | None = None) -> int:
    """Accept a whole-number limit, refusing one the Rust gate cannot take
    with ``ValueError`` rather than the ``OverflowError`` its conversion raises.
    """
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= _COUNT_MAX:
        named = f" for `{subject}`" if subject else ""
        raise _PolicyFieldError(
            code,
            f"{code}{named} must be a whole number between 0 and {_COUNT_MAX}, got {value!r}",
        )
    return value


def _dimension_name(name: _Any, *, setting: str) -> str:
    if name not in _QUALITY_DIMENSIONS:
        valid = ", ".join(_QUALITY_DIMENSIONS)
        raise _PolicyFieldError(
            setting,
            f"{setting}: unknown quality dimension {name!r}. Valid: {valid}",
        )
    return str(name)


def _column_names(key: str, value: _Sequence[str] | None) -> list[str]:
    """A list of column names, sorted and without repeats."""
    # A bare string is a sequence of characters, never a list of columns,
    # and a one-shot iterator would be consumed by the check below.
    if value is not None and (
        not isinstance(value, _Sequence)
        or isinstance(value, (str, bytes))
        or not all(isinstance(column, str) for column in value)
    ):
        raise _PolicyFieldError(key, f"{key} must be a list of column names, got {value!r}")
    return sorted(set(value or ()))


def _unique_requirements(value: _UniqueColumns | None) -> tuple[list[str], list[list[str]]]:
    columns: set[str] = set()
    groups: set[tuple[str, ...]] = set()
    if value is not None and (
        not isinstance(value, _Sequence)
        or isinstance(value, (str, bytes))
        or not all(isinstance(item, _Sequence) and not isinstance(item, bytes) for item in value)
    ):
        raise _PolicyFieldError(
            "unique_columns",
            f"unique_columns must be a list of column names or groups, got {value!r}",
        )
    for item in value or ():
        if isinstance(item, str):
            columns.add(item)
            continue
        if (
            not item
            or not all(isinstance(column, str) for column in item)
            or len(set(item)) != len(item)
        ):
            raise _PolicyFieldError(
                "unique_columns",
                "unique_columns groups must be nonempty sequences of distinct column names, "
                f"got {item!r}",
            )
        groups.add(tuple(item))
    return sorted(columns), [list(group) for group in sorted(groups)]


class _Policy:
    """The evaluator. Constructed from :meth:`ProfileReport.check` keywords."""

    def __init__(
        self,
        *,
        min_rows: int | None,
        min_quality_score: float | None,
        min_dimension_scores: _Mapping[str, float] | None,
        max_null_percentage: _Mapping[str, float] | float | None,
        max_duplicate_rows: int | None,
        require_metrics: _Sequence[str] | None,
        scope: str,
        max_null_count: _Mapping[str, int] | int | None = None,
        max_invalid_percentage: _Mapping[str, float] | None = None,
        max_invalid_count: _Mapping[str, int] | None = None,
        max_date_age: _Mapping[str, int] | None = None,
        max_date_gap: _Mapping[str, int] | None = None,
        min_value: _Mapping[str, float] | None = None,
        max_value: _Mapping[str, float] | None = None,
        column_types: _Mapping[str, str] | None = None,
        unique_columns: _UniqueColumns | None = None,
        baseline: _RustProfileReport | str | None = None,
        allow_missing_baseline: bool = False,
        max_quality_score_drop: float | None = None,
        max_dimension_score_drops: _Mapping[str, float] | None = None,
        max_null_percentage_increase: _Mapping[str, float] | float | None = None,
        max_null_count_increase: _Mapping[str, int] | int | None = None,
        forbid_value_changes: _Sequence[str] | None = None,
        forbid_date_regression: _Sequence[str] | None = None,
        max_date_lag_increase: _Mapping[str, int] | None = None,
        max_unchanged_days: int | None = None,
        max_distinct_drop: _Mapping[str, float] | float | None = None,
        max_row_count_drop: float | None = None,
        max_row_count_growth: float | None = None,
        require_columns: _Sequence[str] | None = None,
        forbid_removed_columns: bool = False,
        forbid_added_columns: bool = False,
        forbid_findings: _Sequence[str] | None = None,
        timeliness_clock: str = "fixed",
    ) -> None:
        if scope not in _SCOPES:
            raise _PolicyFieldError(
                "scope",
                f"scope must be one of {_SCOPES}, got {scope!r}",
            )
        self.scope = scope

        if timeliness_clock not in _TIMELINESS_CLOCKS:
            raise _PolicyFieldError(
                "timeliness_clock",
                f"timeliness_clock must be one of {_TIMELINESS_CLOCKS}, got {timeliness_clock!r}",
            )
        self.timeliness_clock = timeliness_clock

        self.min_rows = None if min_rows is None else _count("min_rows", min_rows)

        self.min_quality_score = (
            None
            if min_quality_score is None
            else _percentage("min_quality_score", None, min_quality_score)
        )

        self.min_dimension_scores: dict[str, float] = {}
        for name, value in (min_dimension_scores or {}).items():
            dimension = _dimension_name(name, setting="min_dimension_scores")
            self.min_dimension_scores[dimension] = _percentage(
                "min_dimension_score",
                dimension,
                value,
                policy_key="min_dimension_scores",
            )

        self.max_null_percentage: dict[str, float] = {}
        self.max_null_percentage_any: float | None = None
        if isinstance(max_null_percentage, _Mapping):
            for column, value in max_null_percentage.items():
                limit = _percentage(
                    "max_null_percentage", None if column == "*" else str(column), value
                )
                if column == "*":
                    self.max_null_percentage_any = limit
                else:
                    self.max_null_percentage[str(column)] = limit
        elif max_null_percentage is not None:
            self.max_null_percentage_any = _percentage(
                "max_null_percentage", None, max_null_percentage
            )

        self.max_null_count: dict[str, int] = {}
        self.max_null_count_any: int | None = None
        if isinstance(max_null_count, _Mapping):
            for column, value in max_null_count.items():
                limit = _count("max_null_count", value, None if column == "*" else str(column))
                if column == "*":
                    self.max_null_count_any = limit
                else:
                    self.max_null_count[str(column)] = limit
        elif max_null_count is not None:
            self.max_null_count_any = _count("max_null_count", max_null_count)

        self.max_invalid_percentage = _invalid_percentages(max_invalid_percentage)
        self.max_invalid_count = _invalid_counts(max_invalid_count)

        self.max_duplicate_rows = (
            None if max_duplicate_rows is None else _count("max_duplicate_rows", max_duplicate_rows)
        )

        self.unique_columns, self.unique_keys = _unique_requirements(unique_columns)

        self.max_date_age = _date_columns("max_date_age", max_date_age)
        self.max_date_gap = _date_columns("max_date_gap", max_date_gap)
        self.min_value = _value_bounds("min_value", min_value)
        self.max_value = _value_bounds("max_value", max_value)
        self.column_types = _column_types(column_types)
        for column, low in self.min_value.items():
            if column in self.max_value and low > self.max_value[column]:
                raise _PolicyFieldError(
                    "value_bounds",
                    f"value bounds for `{column}` cannot be satisfied: "
                    f"min_value ({low}) exceeds max_value ({self.max_value[column]})",
                )

        self.max_quality_score_drop = (
            None
            if max_quality_score_drop is None
            else _percentage("max_quality_score_drop", None, max_quality_score_drop)
        )

        self.max_dimension_score_drops: dict[str, float] = {}
        for name, value in (max_dimension_score_drops or {}).items():
            dimension = _dimension_name(name, setting="max_dimension_score_drops")
            self.max_dimension_score_drops[dimension] = _percentage(
                "max_dimension_score_drop",
                dimension,
                value,
                policy_key="max_dimension_score_drops",
            )

        self.max_null_percentage_increase: dict[str, float] = {}
        self.max_null_percentage_increase_any: float | None = None
        if isinstance(max_null_percentage_increase, _Mapping):
            for column, value in max_null_percentage_increase.items():
                limit = _percentage(
                    "max_null_percentage_increase",
                    None if column == "*" else str(column),
                    value,
                )
                if column == "*":
                    self.max_null_percentage_increase_any = limit
                else:
                    self.max_null_percentage_increase[str(column)] = limit
        elif max_null_percentage_increase is not None:
            self.max_null_percentage_increase_any = _percentage(
                "max_null_percentage_increase", None, max_null_percentage_increase
            )

        self.max_null_count_increase: dict[str, int] = {}
        self.max_null_count_increase_any: int | None = None
        if isinstance(max_null_count_increase, _Mapping):
            for column, value in max_null_count_increase.items():
                limit = _count(
                    "max_null_count_increase", value, None if column == "*" else str(column)
                )
                if column == "*":
                    self.max_null_count_increase_any = limit
                else:
                    self.max_null_count_increase[str(column)] = limit
        elif max_null_count_increase is not None:
            self.max_null_count_increase_any = _count(
                "max_null_count_increase", max_null_count_increase
            )

        self.max_distinct_drop: dict[str, float] = {}
        self.max_distinct_drop_any: float | None = None
        if isinstance(max_distinct_drop, _Mapping):
            for column, value in max_distinct_drop.items():
                limit = _percentage(
                    "max_distinct_drop",
                    None if column == "*" else str(column),
                    value,
                )
                if column == "*":
                    self.max_distinct_drop_any = limit
                else:
                    self.max_distinct_drop[str(column)] = limit
        elif max_distinct_drop is not None:
            self.max_distinct_drop_any = _percentage("max_distinct_drop", None, max_distinct_drop)

        self.max_row_count_drop = (
            None
            if max_row_count_drop is None
            else _percentage("max_row_count_drop", None, max_row_count_drop)
        )
        self.max_row_count_growth = (
            None
            if max_row_count_growth is None
            else _growth_percentage("max_row_count_growth", max_row_count_growth)
        )

        self.require_columns = _column_names("require_columns", require_columns)
        self.forbid_value_changes = _column_names("forbid_value_changes", forbid_value_changes)
        self.forbid_date_regression = _column_names(
            "forbid_date_regression", forbid_date_regression
        )
        self.max_date_lag_increase = _date_columns("max_date_lag_increase", max_date_lag_increase)
        self.max_unchanged_days = (
            None if max_unchanged_days is None else _days("max_unchanged_days", max_unchanged_days)
        )
        for key, value in (
            ("forbid_removed_columns", forbid_removed_columns),
            ("forbid_added_columns", forbid_added_columns),
        ):
            if not isinstance(value, bool):
                raise _PolicyFieldError(key, f"{key} must be True or False, got {value!r}")
        self.forbid_removed_columns = forbid_removed_columns
        self.forbid_added_columns = forbid_added_columns

        if forbid_findings is not None and (
            not isinstance(forbid_findings, _Sequence)
            or isinstance(forbid_findings, (str, bytes))
            or not all(isinstance(code, str) for code in forbid_findings)
        ):
            raise _PolicyFieldError(
                "forbid_findings",
                f"forbid_findings must be a list of findings codes, got {forbid_findings!r}",
            )
        known = _finding_codes()
        unknown = sorted(set(forbid_findings or ()) - set(known))
        if unknown:
            raise _PolicyFieldError(
                "forbid_findings",
                f"forbid_findings: unknown findings code {unknown[0]!r}. Valid: {', '.join(known)}",
            )
        self.forbid_findings = sorted(set(forbid_findings or ()), key=known.index)

        self.baseline = baseline
        if not isinstance(allow_missing_baseline, bool):
            raise _PolicyFieldError(
                "allow_missing_baseline", "allow_missing_baseline must be True or False"
            )
        self.allow_missing_baseline = allow_missing_baseline
        if baseline is None and not allow_missing_baseline and self._has_change_rules():
            raise _PolicyFieldError(
                "baseline",
                "a rule about change (max_quality_score_drop, max_dimension_score_drops, "
                "max_null_percentage_increase, max_null_count_increase, max_distinct_drop, "
                "forbid_value_changes, forbid_date_regression, max_date_lag_increase, "
                "max_unchanged_days, max_row_count_drop, max_row_count_growth, "
                "forbid_removed_columns, forbid_added_columns) needs a baseline report "
                "to compare against",
            )

        self.require_quality = False
        self.require_dimensions: set[str] = set()
        for metric in require_metrics or ():
            if metric == "quality":
                self.require_quality = True
            else:
                self.require_dimensions.add(_dimension_name(metric, setting="require_metrics"))

        if not (
            self.min_rows is not None
            or self.min_quality_score is not None
            or self.min_dimension_scores
            or self.max_null_percentage
            or self.max_null_percentage_any is not None
            or self.max_null_count
            or self.max_null_count_any is not None
            or self.max_invalid_percentage
            or self.max_invalid_count
            or self.max_duplicate_rows is not None
            or self.unique_columns
            or self.unique_keys
            or self.max_date_age
            or self.max_date_gap
            or self.min_value
            or self.max_value
            or self.column_types
            or self.require_quality
            or self.require_dimensions
            or self.require_columns
            or self.forbid_findings
            or self._has_change_rules()
        ):
            raise ValueError("check() states no requirement; a gate must check something")

    def _has_change_rules(self) -> bool:
        return (
            self.max_quality_score_drop is not None
            or bool(self.max_dimension_score_drops)
            or bool(self.max_null_percentage_increase)
            or self.max_null_percentage_increase_any is not None
            or bool(self.max_null_count_increase)
            or self.max_null_count_increase_any is not None
            or bool(self.forbid_value_changes)
            or bool(self.forbid_date_regression)
            or bool(self.max_date_lag_increase)
            or self.max_unchanged_days is not None
            or bool(self.max_distinct_drop)
            or self.max_distinct_drop_any is not None
            or self.max_row_count_drop is not None
            or self.max_row_count_growth is not None
            or self.forbid_removed_columns
            or self.forbid_added_columns
        )

    # -- evaluation ---------------------------------------------------------

    def evaluate(self, native: _RustProfileReport | None) -> QualityGateResult:
        """Evaluate against a report's runtime object, ``None`` for a report
        restored from a flat summary."""
        if native is None:
            # A flat summary (`to_dict()` output, or a file saved before 0.12)
            # is not a runtime report, and the gate evaluates runtime reports
            # only. Its missing provenance cannot be recovered by converting it.
            raise ValueError(
                "check() needs a report profiled by dataprof or loaded from the "
                "JSON that save() and to_json() write; this one was loaded from a "
                "flat to_dict() summary, which does not record the provenance the "
                "gate decides on. Profile the source again, or load its saved JSON."
            )
        document = _json.loads(
            native.quality_gate_json(
                min_rows=self.min_rows,
                min_quality_score=self.min_quality_score,
                min_dimension_scores=list(self.min_dimension_scores.items()),
                max_null_percentage=list(self.max_null_percentage.items()),
                max_null_percentage_any=self.max_null_percentage_any,
                max_null_count=list(self.max_null_count.items()),
                max_null_count_any=self.max_null_count_any,
                max_invalid_percentage=list(self.max_invalid_percentage.items()),
                max_invalid_count=list(self.max_invalid_count.items()),
                max_duplicate_rows=self.max_duplicate_rows,
                unique_columns=self.unique_columns,
                unique_keys=self.unique_keys,
                max_date_age=list(self.max_date_age.items()),
                max_date_gap=list(self.max_date_gap.items()),
                min_value=list(self.min_value.items()),
                max_value=list(self.max_value.items()),
                column_types=list(self.column_types.items()),
                require_quality=self.require_quality,
                require_dimensions=sorted(self.require_dimensions),
                scope=self.scope,
                baseline=self.baseline,
                allow_missing_baseline=self.allow_missing_baseline,
                max_quality_score_drop=self.max_quality_score_drop,
                max_dimension_score_drops=list(self.max_dimension_score_drops.items()),
                max_null_percentage_increase=list(self.max_null_percentage_increase.items()),
                max_null_percentage_increase_any=self.max_null_percentage_increase_any,
                max_null_count_increase=list(self.max_null_count_increase.items()),
                max_null_count_increase_any=self.max_null_count_increase_any,
                forbid_value_changes=self.forbid_value_changes,
                forbid_date_regression=self.forbid_date_regression,
                max_date_lag_increase=list(self.max_date_lag_increase.items()),
                max_unchanged_days=self.max_unchanged_days,
                max_distinct_drop=list(self.max_distinct_drop.items()),
                max_distinct_drop_any=self.max_distinct_drop_any,
                max_row_count_drop=self.max_row_count_drop,
                max_row_count_growth=self.max_row_count_growth,
                require_columns=self.require_columns,
                forbid_removed_columns=self.forbid_removed_columns,
                forbid_added_columns=self.forbid_added_columns,
                forbid_findings=self.forbid_findings,
                timeliness_clock=self.timeliness_clock,
            )
        )
        return _result_from_document(document)


#: Keys of a Rust check document that map to a field of their own; every
#: other key belongs to the flattened not-evaluated reason.
_CHECK_FIELDS = (
    "code",
    "column",
    "dimension",
    "expected",
    "observed",
    "scope",
    "evidence",
    "bounds",
    "baseline",
    "finding",
    "findings",
    "key",
    "status",
    "message",
)


def _check_from_document(document: dict[str, _Any]) -> QualityCheck:
    reason = {key: value for key, value in document.items() if key not in _CHECK_FIELDS}
    return QualityCheck(
        code=document["code"],
        column=document.get("column"),
        dimension=document.get("dimension"),
        expected=document["expected"],
        observed=document.get("observed"),
        scope=document["scope"],
        evidence=document["evidence"],
        bounds=document.get("bounds"),
        baseline=document.get("baseline"),
        finding=document.get("finding"),
        findings=tuple(document.get("findings", ())),
        key=document.get("key"),
        status=document["status"],
        reason=reason or None,
        message=document["message"],
    )


def _result_from_document(document: dict[str, _Any]) -> QualityGateResult:
    return QualityGateResult(
        verdict=document["verdict"],
        scope=document["scope"],
        evidence=document["evidence"],
        checks=tuple(_check_from_document(check) for check in document["checks"]),
        baseline=document.get("baseline"),
        generator=document["generator"],
        source_identity=document["source_identity"],
        baseline_missing=document.get("baseline_missing", False),
        schema_version=document["schema_version"],
    )


#: Default row-count drop allowance (%) for a baseline-derived starter policy.
_STARTER_ROW_DROP_PERCENT = 5.0
#: Minimum row count before a baseline column is treated as a unique key.
_STARTER_UNIQUE_MIN_ROWS = 50
#: Column types excluded from derived unique-key rules.
_STARTER_UNIQUE_EXCLUDED_TYPES = frozenset({"float", "boolean", "nested"})
#: Column reservoir capacity used by older reports without date_statistics.
_STARTER_SAMPLE_CAPACITY = 10_000


def _date_statistics_complete(
    metric_semantics: dict[str, _Any], non_null: int, type_homogeneity: _Any
) -> bool:
    """Mirror Rust ``date_statistics_evidence()`` for starter-policy gating."""
    if metric_semantics.get("date_statistics") == "every_value":
        return True
    if metric_semantics.get("value_facts") == "scan_tallies":
        return non_null <= _STARTER_SAMPLE_CAPACITY
    if isinstance(type_homogeneity, dict):
        classified = sum(
            v for v in type_homogeneity.values() if isinstance(v, int) and not isinstance(v, bool)
        )
        return classified >= non_null
    return False


def _derive_starter_policy(baseline: _Any) -> dict[str, _Any]:
    """Derive a conservative, deterministic starter policy from a baseline report.

    Includes only rules that the baseline has enough evidence to evaluate under
    ``scope="full_source"`` without raising false alarms on healthy refreshes.
    Returns a plain JSON-serializable dict compatible with ``report.check()``
    and ``python -m dataprof.check --policy``.
    """
    summary = baseline.to_dict()
    execution = summary.get("execution") or {}
    full_read = (
        execution.get("source_exhausted") is True
        and execution.get("sampling_applied") is False
        and execution.get("truncation_reason") is None
        and execution.get("error_count") == 0
    )

    metric_semantics: dict[str, _Any] = baseline.metric_semantics or {}

    policy: dict[str, _Any] = {}
    if baseline.rows >= 1:
        policy["min_rows"] = 1
        if full_read:
            policy["max_row_count_drop"] = _STARTER_ROW_DROP_PERCENT
    if baseline.columns >= 1:
        policy["forbid_removed_columns"] = True

    column_types: dict[str, str] = {}
    unique_columns: list[str] = []
    max_null_count_increase: dict[str, int] = {}
    forbid_date_regression: list[str] = []

    # The null-count delta and text-date regression rules compare a recorded
    # definition on both sides; a baseline that did not record it would leave
    # the rule not evaluated even against an unchanged source.
    null_tokens_recorded = metric_semantics.get("null_tokens") is not None
    date_forms_recorded = metric_semantics.get("date_forms") is not None

    for name in baseline:
        # "*" means every column in the null rules and is refused by the
        # column-naming rules, so a column literally named "*" gets none.
        if name == "*":
            continue
        col = baseline[name]
        non_null = col.total_count - col.null_count
        dtype = col.data_type

        if non_null > 0 and dtype in _DATA_TYPES:
            column_types[name] = dtype

        if (
            full_read
            and col.null_count == 0
            and col.total_count >= _STARTER_UNIQUE_MIN_ROWS
            and col.unique_count is not None
            and col.unique_count_is_approximate is False
            and col.unique_count == col.total_count
            and dtype not in _STARTER_UNIQUE_EXCLUDED_TYPES
        ):
            unique_columns.append(name)
            if null_tokens_recorded:
                max_null_count_increase[name] = 0

        if (
            full_read
            and dtype == "date"
            and null_tokens_recorded
            and date_forms_recorded
            and isinstance(col.max_datetime, str)
            and col.max_datetime != ""
            and _date_statistics_complete(metric_semantics, non_null, col.type_homogeneity)
        ):
            forbid_date_regression.append(name)

    if column_types:
        policy["column_types"] = column_types
    if unique_columns:
        policy["unique_columns"] = unique_columns
    if max_null_count_increase:
        policy["max_null_count_increase"] = max_null_count_increase
    if forbid_date_regression:
        policy["forbid_date_regression"] = forbid_date_regression

    # A sampled read can miss ragged rows, and an unrecorded count is no
    # evidence of a clean file.
    if full_read and baseline.source_format == "csv" and execution.get("ragged_row_count") == 0:
        baseline_finding_codes = {finding.code for finding in baseline.findings()}
        if "ragged_rows" not in baseline_finding_codes:
            policy["forbid_findings"] = ["ragged_rows"]

    return policy
