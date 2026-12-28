"""Type stubs for _gate."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from typing import Any, Literal

_Verdict = Literal["pass", "fail", "inconclusive"]
_UniqueColumns = Sequence[str | Sequence[str]]

class QualityCheck:
    """One requirement and what the report said about it."""

    code: str
    expected: dict[str, Any]
    scope: str
    evidence: dict[str, Any]
    status: Literal["passed", "failed", "not_evaluated", "not_applicable"]
    message: str
    column: str | None
    dimension: str | None
    observed: float | int | str | None
    reason: dict[str, Any] | None
    bounds: dict[str, Any] | None
    baseline: dict[str, Any] | None
    finding: str | None
    findings: tuple[dict[str, Any], ...]
    key: dict[str, Any] | None
    baseline_column: str | None
    unexpected_values: dict[str, Any] | None
    group: tuple[str | None, ...] | None
    violation_count: int | None

    def __init__(
        self,
        code: str,
        expected: dict[str, Any],
        scope: str,
        evidence: dict[str, Any],
        status: Literal["passed", "failed", "not_evaluated", "not_applicable"],
        message: str,
        column: str | None = ...,
        dimension: str | None = ...,
        observed: float | int | str | None = ...,
        reason: dict[str, Any] | None = ...,
        bounds: dict[str, Any] | None = ...,
        baseline: dict[str, Any] | None = ...,
        finding: str | None = ...,
        findings: tuple[dict[str, Any], ...] = ...,
        key: dict[str, Any] | None = ...,
        baseline_column: str | None = ...,
        unexpected_values: dict[str, Any] | None = ...,
        group: tuple[str | None, ...] | None = ...,
        violation_count: int | None = ...,
    ) -> None: ...
    @property
    def is_violation(self) -> bool: ...
    def to_dict(self) -> dict[str, Any]: ...

class QualityGateResult:
    """The structured result of evaluating a policy against a report."""

    verdict: _Verdict
    scope: str
    evidence: dict[str, Any]
    checks: tuple[QualityCheck, ...]
    baseline: dict[str, Any] | None
    generator: dict[str, Any] | None
    source_identity: dict[str, Any] | None
    baseline_missing: bool
    schema_version: int

    def __init__(
        self,
        verdict: _Verdict,
        scope: str,
        evidence: dict[str, Any],
        checks: tuple[QualityCheck, ...] = ...,
        baseline: dict[str, Any] | None = ...,
        generator: dict[str, Any] | None = ...,
        source_identity: dict[str, Any] | None = ...,
        baseline_missing: bool = ...,
        schema_version: int = ...,
    ) -> None: ...
    @property
    def passed(self) -> bool: ...
    @property
    def violations(self) -> list[QualityCheck]: ...
    @property
    def unevaluated(self) -> list[QualityCheck]: ...
    def __bool__(self) -> bool: ...
    def __iter__(self) -> Iterator[QualityCheck]: ...
    def to_dict(self) -> dict[str, Any]: ...
    def to_json(self, indent: int = ...) -> str: ...
    def __str__(self) -> str: ...

def combine_verdicts(results: Iterable[QualityGateResult]) -> _Verdict: ...
def _check_summary(check: QualityCheck) -> str: ...
def _open_check_lines(checks: Iterable[QualityCheck]) -> list[str]: ...
def _summary_lines(
    result: QualityGateResult, *, version: str, baseline_path: object = ...
) -> list[str]: ...
def _real_number(value: Any) -> float: ...
def _derive_starter_policy(baseline: Any) -> dict[str, Any]: ...
def _starter_policy_with_omissions(
    baseline: Any,
) -> tuple[dict[str, Any], dict[str, list[str]]]: ...
def _result_from_document(document: dict[str, Any]) -> QualityGateResult: ...

class _PolicyFieldError(ValueError):
    key: str

    def __init__(self, key: str, message: str) -> None: ...

class _Policy:
    unique_keys: list[list[str]]
    unique_columns: list[str]
    value_counts: dict[str, int]
    value_bounds: dict[str, tuple[float | None, float | None]]

    def __init__(self, *, baseline: Any = ..., **keywords: Any) -> None: ...
    # Takes the report's runtime object, or `None` for a report restored
    # from a flat summary, which the gate refuses.
    def evaluate(self, native: Any) -> QualityGateResult: ...
