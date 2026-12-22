"""``ProfileReport.check()``: policy validation, verdicts, and evidence (#376).

The cross-language contract lives in ``test_quality_gate_parity.py``; this file
covers what only the Python surface can be asked — keyword validation, the
result object's accessors, routing to the Rust gate, and a report rebuilt from
a saved document.
"""

from __future__ import annotations

import json
from decimal import Decimal
from fractions import Fraction
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

CSV = (
    "order_id,customer_id,amount\n"
    "A-1,C-1,10\n"
    "A-2,C-2,20\n"
    "A-3,,30\n"
    "A-2,C-2,20\n"
    "A-5,C-3,50\n"
    "A-6,C-4,60\n"
)


@pytest.fixture
def report(tmp_path: Path):
    path = tmp_path / "orders.csv"
    path.write_text(CSV, encoding="utf-8")
    return dp.profile_file(path)


_DIMENSIONS = (
    "completeness",
    "consistency",
    "uniqueness",
    "accuracy",
    "timeliness",
    "validity",
    "precision",
)


def _canonical(report) -> dict[str, Any]:
    """The report's canonical document, the layout `save()` writes."""
    return json.loads(report.to_json())


def _check(result, code: str, **match):
    for check in result.checks:
        if check.code != code:
            continue
        if all(getattr(check, key) == value for key, value in match.items()):
            return check
    raise AssertionError(f"no {code} check matching {match} in {result.to_dict()}")


def test_met_requirements_pass(report):
    result = report.check(min_quality_score=90, max_null_percentage={"*": 20})

    assert result.verdict == "pass"
    assert result.passed
    assert bool(result) is True
    assert result.violations == []
    assert result.unevaluated == []


def test_violation_carries_code_observed_expected_and_column(report):
    result = report.check(max_null_percentage={"customer_id": 10})

    assert result.verdict == "fail"
    assert not result.passed
    (violation,) = result.violations
    assert violation.code == "max_null_percentage"
    assert violation.column == "customer_id"
    assert violation.observed == pytest.approx(16.67)
    assert violation.expected == {"comparison": "at_most", "value": 10.0}
    assert violation.is_violation


def test_a_bare_number_sets_the_limit_for_every_column(report):
    bare = report.check(max_null_percentage=10)
    wildcard = report.check(max_null_percentage={"*": 10})

    assert bare.to_dict() == wildcard.to_dict()
    assert {check.column for check in bare.checks} == {"order_id", "customer_id", "amount"}


def test_a_named_limit_overrides_the_wildcard(report):
    result = report.check(max_null_percentage={"customer_id": 50, "*": 0})

    assert result.verdict == "pass"
    assert _check(result, "max_null_percentage", column="customer_id").expected["value"] == 50.0
    assert _check(result, "max_null_percentage", column="amount").expected["value"] == 0.0


def test_iterating_the_result_yields_its_checks(report):
    result = report.check(max_null_percentage={"*": 50})

    assert list(result) == list(result.checks)
    assert len(result.checks) == 3


def test_result_serializes_to_json(report):
    import json

    result = report.check(min_quality_score=90)
    assert json.loads(result.to_json()) == result.to_dict()


@pytest.mark.parametrize(
    "policy",
    [
        {"min_quality_score": 101},
        {"min_quality_score": -1},
        # Text is not a threshold, even when it spells one (#771).
        {"min_quality_score": "90"},
        {"max_null_percentage": {"amount": "20"}},
        {"min_dimension_scores": {"completeness": "90"}},
        # Too large for a float: a ValueError, not an OverflowError (#771).
        {"min_quality_score": 10**400},
        {"min_quality_score": float("nan")},
        {"max_null_percentage": {"amount": 200}},
        {"min_dimension_scores": {"completeness": 150}},
        {"min_dimension_scores": {"not_a_dimension": 90}},
        {"require_metrics": ["not_a_dimension"]},
        {"max_duplicate_rows": -1},
        {"max_duplicate_rows": 1.5},
        {"max_null_count": -1},
        {"max_null_count": True},
        {"max_null_count": {"amount": 0.5}},
        {"max_null_count": {"amount": "0"}},
        {"max_null_count": {"*": 1 << 64}},
        {"min_rows": -1},
        {"min_rows": 1.5},
        {"min_rows": True},
        {"min_rows": "10"},
        {"min_value": 0},
        {"min_value": {"*": 0}},
        {"min_value": {"amount": "0"}},
        {"min_value": {"amount": True}},
        {"min_value": {"amount": float("nan")}},
        {"min_value": {"amount": float("inf")}},
        {"max_value": {"amount": float("-inf")}},
        {"min_value": {"amount": 10}, "max_value": {"amount": 5}},
        {"column_types": "integer"},
        {"column_types": {"*": "integer"}},
        {"column_types": {"id": "decimal"}},
        {"column_types": {"id": "Integer"}},
        {"column_types": {"id": 123}},
        {"min_quality_score": 90, "scope": "whatever"},
    ],
)
def test_an_unevaluable_policy_raises_rather_than_failing_the_dataset(report, policy):
    """A misconfigured gate is not a failing dataset, and a threshold written
    as a 0..1 ratio must not silently become a gate that never fires."""
    with pytest.raises(ValueError):
        report.check(**policy)


def test_every_real_number_type_is_a_threshold(report):
    """Refusing text must not refuse the numeric types callers pass (#771)."""
    import numpy as np

    for value in (90, 90.0, Decimal("90"), Fraction(90), np.float64(90), np.int64(90)):
        assert report.check(min_quality_score=value).to_dict() == (
            report.check(min_quality_score=90).to_dict()
        ), type(value)


def test_min_rows_alone_catches_a_truncated_batch():
    """#905: ten rows where ten thousand were expected used to pass every
    check; `min_rows` is a requirement on its own and fails it."""
    report = dp.profile({"order_id": [f"O{i}" for i in range(10)]})

    short = report.check(min_rows=10_000)
    assert short.verdict == "fail"
    (check,) = short.checks
    assert (check.code, check.observed, check.expected) == (
        "min_rows",
        10,
        {"comparison": "at_least", "value": 10_000},
    )
    assert report.check(min_rows=10).verdict == "pass"


def test_an_empty_policy_is_rejected(report):
    with pytest.raises(ValueError, match="states no requirement"):
        report.check()


def test_unanalyzed_quality_is_inconclusive_not_a_pass(tmp_path: Path):
    path = tmp_path / "orders.csv"
    path.write_text(CSV, encoding="utf-8")
    report = dp.profile_file(path, metrics=["schema"])

    result = report.check(min_quality_score=90)
    assert result.verdict == "inconclusive"
    assert not result.passed
    check = _check(result, "min_quality_score")
    assert check.observed is None
    assert check.reason == {"reason": "quality_unavailable", "quality_status": "not_requested"}


def test_require_metrics_turns_absence_into_a_violation(tmp_path: Path):
    path = tmp_path / "orders.csv"
    path.write_text(CSV, encoding="utf-8")
    report = dp.profile_file(path, metrics=["schema"])

    result = report.check(min_quality_score=90, require_metrics=["quality"])
    assert result.verdict == "fail"
    assert _check(result, "require_metric").message == "the report carries no quality assessment"


def test_require_metrics_accepts_a_dimension(report):
    result = report.check(require_metrics=["timeliness"])

    assert result.verdict == "fail"
    check = _check(result, "require_metric", dimension="timeliness")
    assert check.message == "the required dimension was not assessed"


def test_a_saved_report_gates_the_same_way(report):
    """A report reloaded from its own document must reach the same verdict;
    otherwise a baseline saved yesterday cannot be gated today."""
    reloaded = dp.ProfileReport.from_dict(_canonical(report))
    policy: dict[str, Any] = {
        "min_quality_score": 90,
        "max_null_percentage": {"customer_id": 10, "*": 20},
    }

    assert reloaded.check(**policy).to_dict() == report.check(**policy).to_dict()


def test_a_null_count_ceiling_states_no_nulls_at_any_row_count(tmp_path: Path):
    """One null in 20,001 rows shows as 0.0%, so a zero percentage limit
    passes it; ``max_null_count`` decides on the count, live and after a save
    and load (#1119)."""
    with_null = dp.profile({"k": [None, *range(20_000)]})
    without_null = dp.profile({"k": list(range(20_001))})
    saved = tmp_path / "with_null.json"
    with_null.save(saved)
    reloaded = dp.ProfileReport.load(saved)

    assert with_null.check(max_null_percentage={"k": 0}).verdict == "pass"
    for report in (with_null, reloaded):
        result = report.check(max_null_count={"k": 0})
        assert result.verdict == "fail"
        check = _check(result, "max_null_count", column="k")
        assert (check.observed, check.expected) == (1, {"comparison": "at_most", "value": 0})
    assert reloaded.check(max_null_count={"k": 0}).to_dict() == (
        with_null.check(max_null_count={"k": 0}).to_dict()
    )
    assert without_null.check(max_null_count={"k": 0}).verdict == "pass"


def test_a_bare_null_count_covers_every_column_and_a_name_overrides_it(report):
    bare = report.check(max_null_count=0)
    assert bare.to_dict() == report.check(max_null_count={"*": 0}).to_dict()
    assert [check.column for check in bare.violations] == ["customer_id"]

    named = report.check(max_null_count={"customer_id": 1, "*": 0})
    assert named.verdict == "pass"
    assert _check(named, "max_null_count", column="customer_id").expected["value"] == 1


def test_a_bad_null_count_names_its_column(report):
    with pytest.raises(ValueError, match="max_null_count for `amount` must be a whole number"):
        report.check(max_null_count={"amount": -1})


def test_a_flat_summary_is_refused(report):
    """A `to_dict()` summary is not a runtime report, and the gate evaluates
    runtime reports only. Refusing names the fix instead of guessing at the
    provenance the summary does not carry."""
    flat = dp.ProfileReport.from_dict(report.to_dict())

    with pytest.raises(ValueError, match=r"flat to_dict\(\) summary"):
        flat.check(min_quality_score=90)


def test_check_is_evaluated_by_the_runtime_gate(report):
    """`check()` hands the policy to the Rust gate and only converts its
    document; nothing is decided in Python."""
    native = report._native_report
    calls: list[str] = []

    class Recorder:
        def quality_gate_json(self, policy: Any, baseline: Any) -> str:
            calls.append(type(policy).__name__)
            return native.quality_gate_json(policy, baseline)

    report._native_report = Recorder()
    try:
        result = report.check(max_null_percentage={"customer_id": 10, "*": 20})
    finally:
        report._native_report = native

    assert calls == ["QualityPolicy"]
    expected = report.check(max_null_percentage={"customer_id": 10, "*": 20})
    assert result.to_dict() == expected.to_dict()


def test_a_document_without_recorded_coverage_is_not_read_as_a_full_scan(report):
    """A report saved before dataprof recorded how its quality numbers were
    obtained does not say whether they cover every scanned row. Unknown
    coverage is not full coverage, so a full-source policy cannot pass on it.
    """
    document = _canonical(report)
    # Pre-0.10 documents carried the metrics flat, with no confidence.
    document["quality"] = document["quality"]["metrics"]
    legacy = dp.ProfileReport.from_dict(document)

    assert legacy.quality_sampled_dimensions is None
    result = legacy.check(min_quality_score=90)
    assert result.verdict == "inconclusive"
    check = _check(result, "min_quality_score")
    assert check.evidence == {"coverage": "incomplete", "reason": "coverage_unrecorded"}
    assert check.reason == {"reason": "evidence_incomplete", "gap": "coverage_unrecorded"}

    # The same report, asked about what was measured, is still decidable.
    assert legacy.check(min_quality_score=90, scope="observed").verdict == "pass"


def test_a_zero_weighted_sampled_dimension_does_not_taint_the_overall_score(report):
    """Weights say what reaches the aggregate, not what was measured.

    The overall score renormalizes over the assessed dimensions, so a sampled
    dimension the weights exclude cannot move it. Withholding the aggregate
    because of one would refuse a verdict the number does not depend on.
    """
    document = _canonical(report)
    document["quality"]["confidence"] = {
        "Mixed": {
            "exact_dimensions": ["completeness"],
            "sampled_dimensions": ["consistency"],
            "sample_size": report.rows,
        }
    }
    # Only completeness is weighted, so consistency does not contribute.
    weights = dict.fromkeys(_DIMENSIONS, 0.0)
    weights["completeness"] = 1.0
    document["quality"]["metrics"]["score_weights"] = weights
    loaded = dp.ProfileReport.from_dict(document)
    assert loaded.quality is not None
    assert loaded.quality.assessed_dimensions() == ["completeness"]

    result = loaded.check(min_quality_score=1, min_dimension_scores={"consistency": 1})
    assert _check(result, "min_quality_score").evidence == {"coverage": "complete"}
    assert _check(result, "min_dimension_score").evidence == {
        "coverage": "incomplete",
        "reason": "quality_sampled",
    }


def test_quality_sampled_dimensions_round_trips(report):
    assert report.quality_sampled_dimensions == []
    assert report.to_dict()["quality"]["sampled_dimensions"] == []
    assert dp.ProfileReport.from_dict(report.to_dict()).quality_sampled_dimensions == []


def _large_report(tmp_path: Path):
    path = tmp_path / "wide.csv"
    rows = "\n".join(f"K-{n},{n % 7}" for n in range(12_000))
    path.write_text(f"key,bucket\n{rows}\n", encoding="utf-8")
    # Cap the exact duplicate-row set so uniqueness is estimated past the cap
    # while the scan itself remains complete (source_exhausted, not row-sampled).
    return dp.profile_file(path, duplicate_rows_exact_limit=100)


def test_a_fully_read_large_file_is_gated_on_its_whole_source_interval(tmp_path: Path):
    """The case an execution-metadata-only gate gets wrong.

    Quality metrics come from a bounded reservoir (10,000 values per column),
    so a file larger than that carries a sampled score even though the source
    was exhausted and no row sampler ran. ``source_exhausted`` and
    ``sampling_applied`` both say the scan covered everything, and they are
    both right -- about the scan. The score is an estimate, so a policy about
    the whole source is decided on the interval the report records for it.
    """
    report = _large_report(tmp_path)
    assert report.source_exhausted
    assert not report.sampling_applied
    assert report.quality_sampled_dimensions, (
        "the reservoir did not bind; this test no longer reaches the case it guards"
    )
    bounds = report.quality_score_bounds
    assert bounds is not None and bounds["confidence_level"] == 0.999
    interval = bounds["overall_score"]
    assert interval["lower"] <= report.quality_score <= interval["upper"] < 100.01

    result = report.check(min_quality_score=1)
    assert result.verdict == "pass"
    assert result.evidence == {"coverage": "complete"}
    check = _check(result, "min_quality_score")
    # Still recorded as sampled: the decision rests on the interval, not on a
    # claim that every value was measured.
    assert check.evidence == {"coverage": "incomplete", "reason": "quality_sampled"}
    assert check.bounds == {**interval, "confidence_level": 0.999}

    inside = report.check(min_quality_score=100)
    assert inside.verdict == "inconclusive"
    check = _check(inside, "min_quality_score")
    assert check.reason == {"reason": "evidence_incomplete", "gap": "quality_sampled"}
    assert check.bounds is not None

    # Asked about what the metrics measured, the same report decides on the
    # sampled score itself and records no interval.
    observed = report.check(min_quality_score=1, scope="observed")
    assert observed.verdict == "pass"
    assert _check(observed, "min_quality_score").bounds is None


def test_score_bounds_survive_every_saved_form(tmp_path: Path):
    report = _large_report(tmp_path)
    bounds = report.quality_score_bounds
    assert bounds is not None

    assert report.to_dict()["quality"]["score_bounds"] == bounds
    assert dp.ProfileReport.from_dict(report.to_dict()).quality_score_bounds == bounds
    saved = tmp_path / "report.json"
    report.save(saved)
    reloaded = dp.ProfileReport.load(saved)
    assert reloaded.quality_score_bounds == bounds
    policy: dict[str, Any] = {"min_quality_score": 1, "min_dimension_scores": {"consistency": 99}}
    assert reloaded.check(**policy).to_dict() == report.check(**policy).to_dict()


def test_an_exact_report_has_no_score_bounds(report):
    assert report.quality_score_bounds is None
    assert "score_bounds" not in report.to_dict()["quality"]


def test_score_bounds_are_a_copy(tmp_path: Path):
    report = _large_report(tmp_path)
    report.quality_score_bounds["overall_score"]["lower"] = 0.0
    assert report.quality_score_bounds["overall_score"]["lower"] > 0.0


def test_a_duplicate_column_name_resolves_to_the_first_profile(report):
    """The gate reads the first profile of a repeated name.

    Most input paths reject duplicate column names outright, but a report
    rebuilt from a document can carry them, and reading a different profile
    than the rest of the report would be a silent disagreement.
    """
    document = _canonical(report)
    columns = document["column_profiles"]
    first, second = dict(columns[0]), dict(columns[0])
    first["null_count"] = 0
    second["null_count"] = second["total_count"]
    document["column_profiles"] = [first, second, *columns[1:]]

    result = dp.ProfileReport.from_dict(document).check(max_null_percentage={first["name"]: 50})
    assert _check(result, "max_null_percentage", column=first["name"]).observed == 0.0
    assert result.verdict == "pass"


def test_a_boolean_is_not_a_percentage(report):
    """`True` is 1.0 to `float()`, which would quietly become a 1% floor."""
    with pytest.raises(ValueError):
        report.check(min_quality_score=True)


def test_a_duplicate_limit_past_the_native_range_is_a_policy_error(report):
    """The Rust gate takes the limit as a 64-bit count; a larger one is a
    configuration mistake, reported as one rather than as `OverflowError`."""
    assert report.check(max_duplicate_rows=(1 << 64) - 1).verdict == "pass"
    with pytest.raises(ValueError, match="max_duplicate_rows"):
        report.check(max_duplicate_rows=1 << 64)


def test_an_estimated_duplicate_count_names_the_estimate_as_the_gap(report):
    """Past a million distinct rows the count is estimated although every row
    was read, so the message must not claim rows went unread (#819)."""
    document = _canonical(report)
    document["quality"]["metrics"]["uniqueness"]["duplicate_rows_approximate"] = True
    document["quality"]["confidence"] = {
        "Mixed": {
            "exact_dimensions": ["completeness", "consistency", "accuracy"],
            "sampled_dimensions": ["duplicate_rows"],
            "sample_size": report.rows,
        }
    }
    estimated = dp.ProfileReport.from_dict(document)

    result = estimated.check(max_duplicate_rows=0)

    assert result.verdict == "inconclusive"
    (check,) = result.checks
    # It names the limit the count was made under and the one that would
    # count every row exactly (#1292).
    rows = document["quality"]["metrics"]["uniqueness"]["rows_checked"]
    assert check.message == (
        "the duplicate-row count is an estimate, which can neither witness "
        "duplicates above the allowance nor rule them out. The configured limit was "
        "1000000 distinct rows. Profile again with duplicate_rows_exact_limit set to at "
        f"least {rows}, the rows checked (CLI: --duplicate-rows-exact-limit {rows})."
    )


@pytest.mark.parametrize(
    ("data", "dimensions", "policy"),
    [
        # Both dimensions score 100; their weighted mean is 99.99999999999999.
        (
            {"email": ["a@example.com", "b@example.com"]},
            ["consistency", "validity"],
            {"min_quality_score": 100},
        ),
        # Completeness is 66.666..., shown and saved as 66.67.
        ({"x": [None, 1, 2]}, ["completeness"], {"min_dimension_scores": {"completeness": 66.67}}),
        # The null share is 33.333..., shown as 33.33.
        ({"x": [None, 1, 2]}, ["completeness"], {"max_null_percentage": {"x": 33.33}}),
    ],
)
def test_a_threshold_at_the_shown_value_passes_live_and_loaded(data, dimensions, policy):
    """A threshold equal to the value a check shows is met, and a saved report
    reaches the same verdict as the live one (#1085)."""
    report = dp.profile(data, quality_dimensions=dimensions)
    loaded = dp.ProfileReport.from_json(report.to_json())
    verdicts = (report.check(**policy).verdict, loaded.check(**policy).verdict)
    assert verdicts == ("pass", "pass")


def test_a_result_prints_the_summary_the_command_line_prints():
    result = dp.profile({"x": [None, 1, 2]}).check(min_rows=1, max_null_percentage={"x": 10})
    lines = str(result).split("\n")
    assert lines[0] == (
        f"dataprof {dp.__version__}: fail: 2 checks, 1 violations, 0 unevaluated "
        "(scope: full_source)"
    )
    assert lines[1:] == [
        "  failed: max_null_percentage [x]: "
        + next(check.message for check in result if check.status == "failed")
        + " (observed 33.33, expected at most 10.0)"
    ]


def test_the_text_form_names_the_numbers_each_check_compared():
    baseline = dp.profile({"id": [1, 2, 3, 4], "x": [1, 2, 3, 4]})
    report = dp.profile({"id": [1, 1], "x": [None, 2]})
    result = report.check(
        min_rows=5,
        unique_columns=["id"],
        column_types={"x": "string"},
        require_columns=["gone"],
        max_row_count_drop=10,
        max_null_count_increase={"x": 0},
        baseline=baseline,
    )
    lines = {
        line.split(": ")[1].split(" [")[0]: line
        for line in str(result).split("\n")
        if line.startswith("  failed: ")
    }
    expected_endings = {
        "min_rows": " (observed 2, expected at least 5)",
        "unique_column": " (observed 1, expected at most 0)",
        # No number is compared, so none is added.
        "column_type": "expected string",
        "require_column": "is not in the source the report read",
        "max_row_count_drop": (
            " (observed 2, baseline 4, change -50.0%, "
            "expected a relative change of at least -10.0%)"
        ),
        "max_null_count_increase": (
            " (observed 1, baseline 0, change 1, expected a change of at most 0)"
        ),
    }
    wrong = {
        code: lines.get(code)
        for code, ending in expected_endings.items()
        if not (lines.get(code) or "").endswith(ending)
    }
    assert not wrong


def test_the_text_form_states_the_repeats_of_a_key_once():
    report = dp.profile({"a": [1, 1], "b": [2, 2]}, unique_keys=[["a", "b"]])
    text = str(report.check(unique_columns=[["a", "b"]]))
    assert "(1 repeated row, 1 distinct repeated key)" in text
    assert "observed" not in text.split("(1 repeated row")[1]


def test_the_text_form_shows_the_value_a_partial_scan_read():
    result = dp.profile({"x": [1, 2, 3, 4]}, max_rows=2).check(min_rows=3)
    assert result.verdict == "inconclusive"
    assert str(result).endswith(" (observed 2, expected at least 3)")


@pytest.mark.parametrize(
    ("verdicts", "expected"),
    [
        (["pass"], "pass"),
        (["pass", "pass"], "pass"),
        (["fail"], "fail"),
        (["pass", "fail"], "fail"),
        (["fail", "pass"], "fail"),
        (["inconclusive"], "inconclusive"),
        (["pass", "inconclusive"], "inconclusive"),
        (["inconclusive", "pass"], "inconclusive"),
        (["inconclusive", "fail"], "fail"),
        (["fail", "inconclusive"], "fail"),
        (["pass", "inconclusive", "fail"], "fail"),
    ],
)
def test_combine_verdicts_precedence(verdicts: list[str], expected: str):
    """fail beats inconclusive, which beats pass, regardless of order (#836)."""
    clean = dp.profile({"x": [1, 2, 3]})
    by_verdict = {
        "pass": clean.check(min_rows=1),
        "fail": clean.check(min_rows=10),
        "inconclusive": clean.check(max_null_percentage={"missing": 0}),
    }
    results = [by_verdict[v] for v in verdicts]
    assert [r.verdict for r in results] == verdicts
    assert dp.combine_verdicts(results) == expected
    # Also accepts one-shot iterables such as generators.
    assert dp.combine_verdicts(iter(results)) == expected


def test_combine_verdicts_rejects_empty_and_invalid_inputs():
    passed = dp.profile({"x": [1, 2]}).check(min_rows=1)
    failed = dp.profile({"x": [1, 2]}).check(min_rows=10)

    with pytest.raises(ValueError, match="at least one QualityGateResult"):
        dp.combine_verdicts([])
    with pytest.raises(ValueError, match="at least one QualityGateResult"):
        dp.combine_verdicts(iter(()))

    # QualityGateResult is iterable (yields QualityCheck), so passing a single
    # result directly must fail loudly as a TypeError instead of reading checks.
    with pytest.raises(TypeError, match="iterable of QualityGateResult"):
        dp.combine_verdicts(passed)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="iterable of QualityGateResult"):
        dp.combine_verdicts("pass")  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="QualityGateResult"):
        dp.combine_verdicts(["pass"])  # ty: ignore[invalid-argument-type]
    # Invalid items after a failing result are still rejected (no silent short-circuit).
    with pytest.raises(TypeError, match="QualityGateResult"):
        dp.combine_verdicts([failed, "not-a-result"])  # ty: ignore[invalid-argument-type]

    bogus = dp.QualityGateResult(
        verdict="unknown",  # ty: ignore[invalid-argument-type]
        scope="full_source",
        evidence={"coverage": "complete"},
    )
    with pytest.raises(ValueError, match="unknown verdict"):
        dp.combine_verdicts([failed, bogus])
