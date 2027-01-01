"""Declarative quality gates over a :class:`~dataprof.ProfileReport`.

The policy is read by ``dataprof_runtime::policy_document`` and evaluated by
``dataprof_runtime::quality_gate``, both in Rust. This module hands them the
keywords and turns the result document into the classes below. The shared
fixture in ``tests/fixtures/quality_gate_parity.json`` asserts that document
from both languages.

Nothing here exits the process, prints, or mutates the report: what to do with
a failing gate is the caller's decision.
"""

from __future__ import annotations as _annotations

import json as _json
from collections.abc import (
    Iterable as _Iterable,
    Iterator as _Iterator,
    Mapping as _Mapping,
    Sequence as _Sequence,
)
from dataclasses import dataclass as _dataclass, field as _field
from typing import TYPE_CHECKING, Any as _Any, Literal as _Literal

from ._arguments import _PolicyBounds
from ._dataprof import QualityPolicy as _QualityPolicy, __version__ as _version, _starter_date_forms
from ._report_schema import (
    _DATA_TYPES,
    GATE_RESULT_SCHEMA_VERSION as _SCHEMA_VERSION,
)

if TYPE_CHECKING:  # pragma: no cover - import cycle only matters to type checkers
    from ._dataprof import (
        FlatSummary as _FlatSummary,
        ProfileReport as _RustProfileReport,
    )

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
    #: baseline's: in points, or for ``max_distinct_drop``, ``max_mean_change`` and
    #: the row count rules in percent of the baseline's value. A ``full_source`` score drop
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
    #: The baseline column name read when it differed from ``column`` (after
    #: trimming header whitespace). ``None`` when names matched exactly or
    #: when no baseline column was paired.
    baseline_column: str | None = None
    #: Unexpected-value evidence carried on a failed ``allowed_values`` or
    #: ``forbid_new_values`` check, or format counts for ``forbid_date_format_changes``.
    unexpected_values: dict[str, _Any] | None = None
    #: The key of the group the requirement concerns, one value per grouping
    #: column, with ``None`` for a null. ``None`` on a check about the table.
    group: tuple[str | None, ...] | None = None
    violation_count: int | None = None

    @property
    def is_violation(self) -> bool:
        """True when the check was evaluated and violated."""
        return self.status == "failed"

    def to_dict(self) -> dict[str, _Any]:
        """The check as a JSON-ready document."""
        document: dict[str, _Any] = {"code": self.code}
        if self.column is not None:
            document["column"] = self.column
        if self.baseline_column is not None:
            document["baseline_column"] = self.baseline_column
        if self.group is not None:
            document["group"] = list(self.group)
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
        if self.violation_count is not None:
            document["violation_count"] = self.violation_count
        if self.unexpected_values is not None:
            document["unexpected_values"] = dict(self.unexpected_values)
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


#: The wording of the runtime's ``Expectation``, for the comparisons with a number.
_EXPECTED_WORDING = {
    "at_least": "at least {}",
    "at_most": "at most {}",
    "change_at_least": "a change of at least {}",
    "change_at_most": "a change of at most {}",
    "relative_change_at_least": "a relative change of at least {}%",
    "relative_change_at_most": "a relative change of at most {}%",
    "relative_change_within": "a relative change of at most {}% either way",
}


def _check_numbers(check: QualityCheck) -> str:
    """What the check read and what it required, or nothing when it compared no
    numbers or read none."""
    comparison = check.expected["comparison"]
    wording = _EXPECTED_WORDING.get(comparison)
    if wording is None or check.observed is None:
        return ""
    parts = [f"observed {check.observed}"]
    if check.bounds is not None:
        parts.append(f"estimated between {check.bounds['lower']} and {check.bounds['upper']}")
    if check.baseline is not None:
        if (before := check.baseline.get("observed")) is not None:
            parts.append(f"baseline {before}")
        if (change := check.baseline.get("change")) is not None:
            unit = "%" if comparison.startswith("relative_") else ""
            parts.append(f"change {change}{unit}")
    parts.append(f"expected {wording.format(check.expected['value'])}")
    return f" ({', '.join(parts)})"


def _group_name(group: _Iterable[object] | None) -> str:
    # Quoted, so the group "null" and the group of null keys differ.
    return ", ".join(_json.dumps(value, ensure_ascii=False) for value in group or ())


def _check_summary(check: QualityCheck) -> str:
    subject = next(
        (s for s in (check.column, check.dimension, check.finding) if s is not None), None
    )
    if check.key is not None:
        subject = ", ".join(repr(column) for column in check.key["columns"])
    if check.group is not None:
        key = _group_name(check.group)
        subject = f"group {key}" if subject is None else f"{subject}, group {key}"
    label = f" [{subject}]" if subject is not None else ""
    line = f"{check.status}: {check.code}{label}: {check.message}"
    if check.baseline_column is not None:
        line += f" (baseline column {check.baseline_column!r})"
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
        elif withheld := repeats.get("samples_withheld"):
            line += (
                f". Sample keys withheld: column {withheld['column']!r} "
                f"matches {withheld['reason']}"
            )
    else:
        line += _check_numbers(check)
    return line


_SUMMARY_ORDER = ("failed", "not_evaluated", "not_applicable")
_SUMMARY_GROUP_NAMES = 5


def _open_check_lines(checks: _Iterable[QualityCheck]) -> list[str]:
    """One line per check that did not pass, failures first.

    Excluded groups that share a message share one line, so a long list of them
    does not bury the rest.
    """
    entries: list[tuple[str, list[QualityCheck]]] = []
    excluded: dict[str, list[QualityCheck]] = {}
    for check in checks:
        if check.status == "passed":
            continue
        if check.code == "exclude_group" and check.status == "not_applicable":
            if check.message in excluded:
                excluded[check.message].append(check)
                continue
            members = excluded[check.message] = [check]
        else:
            members = [check]
        entries.append((check.status, members))
    entries.sort(key=lambda entry: _SUMMARY_ORDER.index(entry[0]))
    lines = []
    for status, members in entries:
        if len(members) == 1:
            lines.append(_check_summary(members[0]))
            continue
        names = [_group_name(check.group) for check in members[:_SUMMARY_GROUP_NAMES]]
        if rest := len(members) - len(names):
            names.append(f"{rest} more")
        lines.append(
            f"{status}: exclude_group [{len(members)} groups: {'; '.join(names)}]: "
            f"{members[0].message}"
        )
    return lines


def _summary_lines(
    result: QualityGateResult, *, version: str, baseline_path: object = None
) -> list[str]:
    """The lines of the short summary: verdict, counts, then what did not pass, failures first.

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
    lines.extend(f"  {line}" for line in _open_check_lines(result.checks))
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


class _Policy:
    """The evaluator. Constructed from :meth:`ProfileReport.check` keywords,
    which the runtime reads with the rules it reads a policy file with."""

    def __init__(
        self, *, baseline: _RustProfileReport | _FlatSummary | str | None = None, **keywords: _Any
    ) -> None:
        metrics = keywords.get("require_metrics")
        if isinstance(metrics, _Iterable) and not isinstance(
            metrics, (str, bytes, bytearray, _Mapping)
        ):
            # Order never mattered here, so a set is as good as a list.
            keywords["require_metrics"] = list(metrics)
        self._native = _QualityPolicy(keywords)
        if baseline is None and self._native.needs_baseline:
            raise _PolicyFieldError(
                "baseline",
                "a rule about change (max_quality_score_drop, max_dimension_score_drops, "
                "max_null_percentage_increase, max_null_count_increase, max_distinct_drop, "
                "max_mean_change, "
                "forbid_value_changes, forbid_new_values, forbid_date_regression, "
                "forbid_date_format_changes, "
                "max_date_lag_increase, max_unchanged_days, max_row_count_drop, "
                "max_row_count_growth, forbid_removed_columns, forbid_added_columns, "
                "forbid_removed in groups) needs a baseline report to compare against",
            )
        self._native.require_rules()
        self.baseline = baseline
        #: The column groups of `unique_columns`, for the profile to count.
        self.unique_keys = self._native.unique_keys
        #: Single columns named in `unique_columns` for the whole table.
        self.unique_columns = self._native.unique_columns
        #: The columns and caps needed for `allowed_values` and `forbid_new_values`.
        self.value_counts = self._native.value_counts
        self.value_bounds = _PolicyBounds(
            self._native.value_bounds, self._native.group_value_bounds
        )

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
        document = _json.loads(native.quality_gate_json(self._native, self.baseline))
        return _result_from_document(document)


#: Keys of a Rust check document that map to a field of their own; every
#: other key belongs to the flattened not-evaluated reason.
_CHECK_FIELDS = (
    "code",
    "column",
    "baseline_column",
    "group",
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
    "unexpected_values",
    "violation_count",
    "status",
    "message",
)


def _check_from_document(document: dict[str, _Any]) -> QualityCheck:
    reason = {key: value for key, value in document.items() if key not in _CHECK_FIELDS}
    group = document.get("group")
    return QualityCheck(
        code=document["code"],
        column=document.get("column"),
        baseline_column=document.get("baseline_column"),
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
        unexpected_values=document.get("unexpected_values"),
        violation_count=document.get("violation_count"),
        group=None if group is None else tuple(group),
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
#: Minimum row count before a baseline column is treated as a unique key or
#: as always filled. In a smaller table one null exceeds the null allowance.
_STARTER_COLUMN_RULE_MIN_ROWS = 50
#: Column types excluded from derived unique-key rules. Text is often distinct
#: by chance (intervals, notes), and the report cannot tell that from a key
#: unless ``identifier_columns`` declares it.
_STARTER_UNIQUE_EXCLUDED_TYPES = frozenset({"float", "boolean", "nested", "string"})
#: Allowed rise, in points, of the null percentage of an always-filled column.
_STARTER_NULL_INCREASE_POINTS = 5.0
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
    """Derive the starter policy; see :func:`_starter_policy_with_omissions`."""
    return _starter_policy_with_omissions(baseline)[0]


def _starter_policy_with_omissions(baseline: _Any) -> tuple[dict[str, _Any], dict[str, list[str]]]:
    """Derive a conservative, deterministic starter policy from a baseline report.

    Includes only rules that the baseline has enough evidence to evaluate under
    ``scope="full_source"`` without raising false alarms on healthy refreshes.
    Returns a plain JSON-serializable dict compatible with ``report.check()``
    and ``python -m dataprof.check --policy``, and the columns each rule left
    out only because the baseline records an older date grammar than this
    build reads.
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
    max_null_percentage_increase: dict[str, float] = {}
    forbid_date_regression: list[str] = []

    # Date regression needs the same recorded grammar on both sides. A
    # changed grammar can also retype columns against an unchanged source.
    null_tokens_recorded = metric_semantics.get("null_tokens") is not None
    # Native date columns parse no text grammar, so their regression check
    # compares across grammars.
    same_date_forms, date_retyped, native_dates = (
        _starter_date_forms(baseline._delta_input())
        if metric_semantics.get("date_forms") is not None
        else (False, [], [])
    )
    date_retyped_columns = set(date_retyped)
    native_date_columns = set(native_dates)
    # Rules the grammar change alone left out, so a caller can say so.
    omitted: dict[str, list[str]] = {}
    declared_text_recorded = metric_semantics.get("declared_text_typing") is not None

    for name in baseline:
        # "*" means every column in the null rules and is refused by the
        # column-naming rules, so a column literally named "*" gets none.
        if name == "*":
            continue
        col = baseline[name]
        non_null = col.total_count - col.null_count
        dtype = col.data_type

        # Before declared_text_typing was recorded, a declared text column was
        # numeric with text among its values. It is string now, so the old type
        # would fail an unchanged source, and a failing run promotes no new
        # baseline. No other declared type leaves invalid values in a float.
        retyped_text = (
            not declared_text_recorded
            and dtype == "float"
            and col.native_type is not None
            and col.invalid_count != 0
        )
        if non_null > 0 and dtype in _DATA_TYPES and not retyped_text:
            if name in date_retyped_columns:
                omitted.setdefault("column_types", []).append(name)
            else:
                column_types[name] = dtype

        always_filled = (
            full_read and col.null_count == 0 and col.total_count >= _STARTER_COLUMN_RULE_MIN_ROWS
        )
        if (
            always_filled
            and col.unique_count is not None
            and col.unique_count_is_approximate is False
            and col.unique_count == col.total_count
            and dtype not in _STARTER_UNIQUE_EXCLUDED_TYPES
        ):
            unique_columns.append(name)
            if null_tokens_recorded:
                max_null_count_increase[name] = 0
        elif always_filled and null_tokens_recorded:
            # A column that already held nulls gets no rule: its share moves
            # on healthy refreshes.
            max_null_percentage_increase[name] = _STARTER_NULL_INCREASE_POINTS

        if (
            full_read
            and dtype == "date"
            and null_tokens_recorded
            and metric_semantics.get("date_forms") is not None
            and isinstance(col.max_datetime, str)
            and col.max_datetime != ""
            and _date_statistics_complete(metric_semantics, non_null, col.type_homogeneity)
        ):
            if same_date_forms or name in native_date_columns:
                forbid_date_regression.append(name)
            else:
                omitted.setdefault("forbid_date_regression", []).append(name)

    if column_types:
        policy["column_types"] = column_types
    if unique_columns:
        policy["unique_columns"] = unique_columns
    if max_null_count_increase:
        policy["max_null_count_increase"] = max_null_count_increase
    if max_null_percentage_increase:
        policy["max_null_percentage_increase"] = max_null_percentage_increase
    if forbid_date_regression:
        policy["forbid_date_regression"] = forbid_date_regression

    # A sampled read can miss ragged rows, and an unrecorded count is no
    # evidence of a clean file.
    if full_read and baseline.source_format == "csv" and execution.get("ragged_row_count") == 0:
        baseline_finding_codes = {finding.code for finding in baseline.findings()}
        if "ragged_rows" not in baseline_finding_codes:
            policy["forbid_findings"] = ["ragged_rows"]

    return policy, omitted
