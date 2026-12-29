"""Structured, prioritized findings over a :class:`~dataprof.ProfileReport`.

The rules live in Rust, in ``dataprof_runtime::findings`` (#909). This module
turns the thresholds into the policy those rules apply and the document they
return into the classes below. A report loaded from a flat summary is decoded
once in Rust and evaluated by the same rules. ``tests/fixtures/findings_parity.json``
states the expected findings, and both layers assert them.

Findings are interpretation, not data cleaning. Each one names what was
observed and the evidence behind it, and none carries a raw cell value, though
the pointer of ``nested_records`` names keys of the document. They are derived
on demand and are not part of the serialized report, so a report loaded from
its document yields the same findings as the one that wrote it.
"""

from __future__ import annotations as _annotations

import json as _json
from collections.abc import Iterator as _Iterator
from dataclasses import dataclass as _dataclass, field as _field
from typing import TYPE_CHECKING, Any as _Any, NoReturn as _NoReturn

from ._render import _MIXED_TYPE_PCT, _NULL_HEAVY_PCT
from ._rounding import _r2

if TYPE_CHECKING:  # pragma: no cover - import cycle only matters to type checkers
    from ._report import ProfileReport


@_dataclass(frozen=True)
class Finding:
    """Something in the report that deserves attention.

    ``summary`` is a fixed sentence per ``code``; ``evidence`` carries the
    metric values and thresholds that caused the finding, never a raw cell
    value.
    """

    #: Stable identifier for the rule, e.g. ``"null_heavy"``.
    code: str
    #: ``"warning"`` or ``"info"``.
    severity: str
    #: The metric values and thresholds behind the finding, by name.
    evidence: dict[str, _Any]
    #: A fixed sentence naming what was observed.
    summary: str
    #: The column it concerns, ``None`` for a finding about the whole report.
    column: str | None = None

    def to_dict(self) -> dict[str, _Any]:
        """The finding as a JSON-ready document, as the Rust layer writes it."""
        document: dict[str, _Any] = {"code": self.code, "severity": self.severity}
        if self.column is not None:
            document["column"] = self.column
        document["evidence"] = dict(self.evidence)
        document["summary"] = self.summary
        return document


@_dataclass(frozen=True)
class FindingsResult:
    """The findings a report supports, and the rules that could not look.

    An empty ``findings`` means "looked, found nothing" only for the rules not
    listed in ``not_evaluated``. A rule whose input the report does not carry,
    such as patterns never detected or quality not requested, produces no
    finding and is listed there with the reason. For that reason this object
    has no length, and ``bool()`` on it raises rather than answering: read the
    two fields.
    """

    #: Most severe first; within a severity by code, then report-level before
    #: column-level, then by column position, then by pattern name.
    findings: tuple[Finding, ...] = _field(default_factory=tuple)
    #: ``{"code", "reason", ...}`` per rule that could not be evaluated, by
    #: code then reason. A column rule lists the ``columns`` it could not look
    #: at, and was still evaluated for the others.
    not_evaluated: tuple[dict[str, _Any], ...] = _field(default_factory=tuple)

    def __iter__(self) -> _Iterator[Finding]:
        return iter(self.findings)

    def __bool__(self) -> _NoReturn:
        # Every object is truthy by default, so `if not report.findings():`
        # would never fire, and a falsy answer for "no findings" would read a
        # rule that could not look as clean. Neither is a safe default.
        raise TypeError(
            "a FindingsResult has no truth value: test `result.findings` for what "
            "was found and `result.not_evaluated` for what could not be checked"
        )

    def to_dict(self) -> dict[str, _Any]:
        """The result as a JSON-ready document, as the Rust layer writes it."""
        return {
            "findings": [finding.to_dict() for finding in self.findings],
            "not_evaluated": [dict(entry) for entry in self.not_evaluated],
        }

    def to_json(self, indent: int = 2) -> str:
        """The result as a JSON string."""
        return _json.dumps(self.to_dict(), indent=indent)


def _real_number(value: _Any) -> float:
    """The value as a float, or NaN when it is not a real number.

    Text is refused even when it spells a number: a quoted threshold is more
    likely a mistake than an intent. ``bool`` is refused because ``True`` is
    not a threshold.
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


def _threshold(setting: str, value: _Any) -> float:
    """Accept a percentage in ``(0, 100]`` and return it at 2dp.

    The threshold is applied at the precision a percentage is compared and
    reported at, so the evidence states exactly what was compared. It is
    checked at that precision too: a value that rounds to 0 would report every
    column. Percentages are on the report's 0..100 scale, not 0..1 ratios.
    """
    applied = _r2(_real_number(value))
    if applied is None or not 0.0 < applied <= 100.0:
        raise ValueError(
            f"{setting} must be a percentage above 0 and at most 100 at two decimal "
            f"places, got {value!r}"
        )
    return applied


def _evaluate(
    report: ProfileReport,
    *,
    null_heavy_percentage: float | None,
    mixed_types_percentage: float | None,
) -> FindingsResult:
    """The findings of ``report`` under these thresholds, from the Rust rules.

    A native report is evaluated directly; a report loaded from a flat summary
    is evaluated over its Rust-decoded :class:`FlatSummary` by the same rules.
    """
    null_heavy = _threshold(
        "null_heavy_percentage",
        _NULL_HEAVY_PCT if null_heavy_percentage is None else null_heavy_percentage,
    )
    mixed_types = _threshold(
        "mixed_types_percentage",
        _MIXED_TYPE_PCT if mixed_types_percentage is None else mixed_types_percentage,
    )
    native = report._native_report
    if native is not None:
        document = native.findings_json(null_heavy, mixed_types)
    else:
        flat = report._flat_summary
        if flat is None:
            raise ValueError("findings(): report has neither a native backing nor a flat summary")
        document = flat.findings_json(null_heavy, mixed_types)
    return _result(_json.loads(document))


def _result(document: dict[str, _Any]) -> FindingsResult:
    return FindingsResult(
        findings=tuple(
            Finding(
                code=entry["code"],
                severity=entry["severity"],
                evidence=entry["evidence"],
                summary=entry["summary"],
                column=entry.get("column"),
            )
            for entry in document["findings"]
        ),
        not_evaluated=tuple(document["not_evaluated"]),
    )
