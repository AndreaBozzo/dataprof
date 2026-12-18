"""Baseline-relative quality-gate rules through ProfileReport.check() (#749).

`tests/it/baseline_gate.rs` is the Rust twin. Here the extra routes are the Python
ones: a baseline saved with ``save()`` and one loaded from a flat ``to_dict()``
summary, including one written by 0.11.
"""

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

FIXTURES = Path(__file__).parents[2] / "tests/fixtures"
CLEAN = {"id": [1, 2, 3, 4], "amount": [10, 20, 30, 40]}
WITH_NULLS = {"id": [1, 2, 3, 4], "amount": [10, None, None, 40]}
#: A text column beside spaced ISO datetimes with an offset, and a column of
#: them alone, which 0.14 reads as dates and 0.13 as text (#1340).
SPACED_DATETIMES = {
    "id": [1, 2, 3],
    "event": ["heartbeat", "2026-06-01 12:05:00+00:00", "restart"],
    "logged_at": [
        "2026-06-01 12:00:00+00:00",
        "2026-06-01 12:05:00.250Z",
        "2026-06-02 08:30:00+02:00",
    ],
}
DRIFT: dict[str, Any] = {
    "max_quality_score_drop": 0,
    "max_dimension_score_drops": {"completeness": 0},
    "max_null_percentage_increase": 0,
}


def _find(result, code, subject=None):
    for check in result.checks:
        if check.code == code and subject in (None, check.column, check.dimension):
            return check
    raise AssertionError(f"no {code} check for {subject}")


def _id(report: dp.ProfileReport) -> str:
    return json.loads(report.to_json())["id"]


def _reason(check):
    return None if check.reason is None else check.reason["reason"]


def test_unchanged_data_passes_every_change_rule():
    baseline = dp.profile(CLEAN)
    report = dp.profile(CLEAN)
    result = report.check(baseline=baseline, **DRIFT)

    assert result.verdict == "pass", result.to_dict()
    assert [(check.code, check.column) for check in result.checks] == [
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", None),
        ("max_null_percentage_increase", "id"),
        ("max_null_percentage_increase", "amount"),
    ]
    assert result.baseline is not None
    assert result.baseline["reports"]["a"]["id"] == _id(baseline)
    assert result.baseline["reports"]["b"]["id"] == _id(report)


def test_a_degradation_fails_and_an_improvement_passes():
    clean = dp.profile(CLEAN)
    nulls = dp.profile(WITH_NULLS)
    policy: dict[str, Any] = {
        "max_dimension_score_drops": {"completeness": 5},
        "max_null_percentage_increase": {"amount": 10},
    }

    worse = nulls.check(baseline=clean, **policy)
    assert worse.verdict == "fail"
    assert _find(worse, "max_dimension_score_drop", "completeness").is_violation
    amount = _find(worse, "max_null_percentage_increase", "amount")
    assert amount.is_violation
    assert amount.observed == 50.0
    assert amount.baseline == {
        "observed": 0.0,
        "evidence": {"coverage": "complete"},
        "change": 50.0,
    }
    assert amount.expected == {"comparison": "change_at_most", "value": 10.0}

    assert clean.check(baseline=nulls, **policy).verdict == "pass"


def test_a_change_rule_needs_a_baseline_a_percentage_and_a_report():
    report = dp.profile(CLEAN)
    # Refused by the keyword validator, which names the rules, before the
    # Rust gate is reached.
    with pytest.raises(ValueError, match=r"rule about change \(max_quality_score_drop"):
        report.check(**DRIFT)
    with pytest.raises(ValueError, match="max_null_percentage_increase threshold for `amount`"):
        report.check(baseline=report, max_null_percentage_increase={"amount": 101})
    with pytest.raises(ValueError, match="unknown quality dimension"):
        report.check(baseline=report, max_dimension_score_drops={"freshness": 1})
    with pytest.raises(TypeError, match="baseline must be a dataprof ProfileReport"):
        report.check(baseline=report.to_dict(), max_quality_score_drop=1)  # ty: ignore[invalid-argument-type]
    # A baseline alone is not a requirement.
    with pytest.raises(ValueError, match="states no requirement"):
        report.check(baseline=report)


def test_absolute_and_change_rules_evaluate_together_absolute_first():
    result = dp.profile(WITH_NULLS).check(
        baseline=dp.profile(CLEAN),
        min_rows=1,
        max_null_percentage={"amount": 100},
        max_null_percentage_increase={"amount": 0},
    )
    assert [check.code for check in result.checks] == [
        "min_rows",
        "max_null_percentage",
        "max_null_percentage_increase",
    ]
    assert [check.baseline is not None for check in result.checks] == [False, False, True]
    assert result.verdict == "fail"


def test_a_changed_column_set_leaves_dataset_rules_unevaluated_and_column_rules_decisive():
    baseline = dp.profile(CLEAN)
    added = dp.profile({**CLEAN, "note": [None, None, None, "x"]})
    result = added.check(
        baseline=baseline,
        max_quality_score_drop=0,
        max_dimension_score_drops={"completeness": 0},
        max_null_percentage_increase={"*": 0, "note": 0},
    )

    assert _reason(_find(result, "max_quality_score_drop")) == "schema_changed"
    assert _reason(_find(result, "max_dimension_score_drop")) == "schema_changed"
    # The new column has no baseline: only the rule that names it reads it.
    assert _reason(_find(result, "max_null_percentage_increase", "note")) == "not_in_baseline"
    assert [
        check.column for check in result.checks if check.code == "max_null_percentage_increase"
    ] == ["note", "id", "amount"]
    assert result.verdict == "inconclusive"
    assert result.baseline is not None
    assert result.baseline["schema"]["added"] == ["note"]

    # A shared column's rule still decides: a failure beats the unevaluated
    # dataset-level rules.
    worse = dp.profile({**WITH_NULLS, "note": [None, None, None, "x"]})
    result = worse.check(baseline=baseline, **DRIFT)
    assert result.verdict == "fail"
    # "*" covers the shared columns only; the unnamed new one gets no rule.
    assert [check.column for check in result.checks if check.column] == ["id", "amount"]
    assert _find(result, "max_null_percentage_increase", "amount").is_violation

    removed = dp.profile({"id": [1, 2, 3, 4]})
    result = removed.check(baseline=baseline, max_null_percentage_increase={"amount": 0})
    assert _reason(result.checks[0]) == "column_not_profiled"


def test_a_score_either_side_lacks_is_unevaluated():
    undated = dp.profile({"d": ["abc", "xyz"]})
    dated = dp.profile({"d": ["2026-01-01", "2026-01-02"]})
    policy: dict[str, Any] = {"max_dimension_score_drops": {"timeliness": 0}}

    assert _reason(dated.check(baseline=undated, **policy).checks[0]) == "not_in_baseline"
    assert _reason(undated.check(baseline=undated, **policy).checks[0]) == "not_assessed"


def test_a_setting_leaves_only_the_scores_it_moves_unevaluated():
    data = {"v": [-3, -1, 2, 4]}
    plain = dp.profile(data)
    hinted = dp.profile(data, positive_columns=["v"])
    result = hinted.check(
        baseline=plain,
        max_quality_score_drop=0,
        max_dimension_score_drops={"accuracy": 0, "completeness": 0},
    )

    for check in (
        _find(result, "max_quality_score_drop"),
        _find(result, "max_dimension_score_drop", "accuracy"),
    ):
        assert check.reason == {"reason": "setting_changed", "setting": "positive_columns"}
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"

    # Timeliness reads the temporal hints.
    dates = {"d": ["2026-01-01", "2026-01-02"]}
    result = dp.profile(dates, temporal_columns=["d"]).check(
        baseline=dp.profile(dates),
        max_dimension_score_drops={"timeliness": 0, "completeness": 0},
    )
    assert _find(result, "max_dimension_score_drop", "timeliness").reason == {
        "reason": "setting_changed",
        "setting": "temporal_columns",
    }
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"


def test_a_baseline_that_predates_a_record_leaves_what_depends_on_it_unevaluated(
    tmp_path: Path,
):
    report = dp.profile({"id": [1, 2, 3, 4], "age": [10, 20, 30, 40]})
    summary = report.to_dict()
    # A summary from before 0.10 records no version, and so no hints.
    del summary["schema_version"]
    result = report.check(
        baseline=dp.ProfileReport.from_dict(summary),
        max_dimension_score_drops={"accuracy": 0, "completeness": 0},
    )
    assert _find(result, "max_dimension_score_drop", "accuracy").reason == {
        "reason": "setting_unrecorded",
        "setting": "identifier_columns",
    }
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"

    # A 0.11 summary records no measurement definitions.
    text = (FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text(encoding="utf-8")
    legacy = dp.ProfileReport.from_dict(json.loads(text))
    path = tmp_path / "cities.csv"
    path.write_text("city\n東京\nZürich\nOslo\n\n", encoding="utf-8")
    result = dp.profile(str(path)).check(
        baseline=legacy, max_quality_score_drop=0, max_null_percentage_increase=0
    )
    for check in result.checks:
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "null_tokens",
        }, check.to_dict()
    assert result.verdict == "inconclusive"


def _reached_by(run: str, tmp_path: Path) -> dp.ProfileReport:
    """A run each definition reaches (#1317): a ruled frame, a column whose
    quartiles coincide, a JSON source, and more rows than a column's
    10,000-value quality sample."""
    ruled = {"id": [1, 2, 3, 4], "age": [10, 20, 30, 40]}
    if run == "clean":
        return dp.profile(ruled)
    if run == "flat":
        return dp.profile({"id": [1, 2, 3, 4], "age": [10, 10, 10, 10]})
    if run == "spaced":
        return dp.profile(SPACED_DATETIMES)
    if run == "json":
        path = tmp_path / "clean.json"
        path.write_text(
            json.dumps([{"id": i, "age": a} for i, a in zip(ruled["id"], ruled["age"])])
        )
        return dp.profile(str(path))
    path = tmp_path / "sampled.csv"
    path.write_text("id,age\n" + "".join(f"{row},{10 + row % 97}\n" for row in range(12_000)))
    return dp.profile(str(path))


@pytest.mark.parametrize(
    ("definition", "reads", "other", "run"),
    [
        ("date_forms", "consistency", "uniqueness", "spaced"),
        ("date_forms", "timeliness", "uniqueness", "spaced"),
        ("range_rule_count", "accuracy", "uniqueness", "clean"),
        ("key_uniqueness_units", "uniqueness", "accuracy", "clean"),
        ("key_column_source", "uniqueness", "accuracy", "clean"),
        ("accuracy_comparison", "accuracy", "uniqueness", "clean"),
        ("json_number_reading", "uniqueness", "completeness", "json"),
        ("json_number_reading", "accuracy", "completeness", "json"),
        ("json_number_reading", "consistency", "completeness", "json"),
        ("sampled_score_estimator", "accuracy", "completeness", "sampled"),
    ],
)
def test_a_baseline_without_a_score_definition_leaves_the_scores_reading_it_unevaluated(
    definition: str, reads: str, other: str, run: str, tmp_path: Path
):
    # Every other definition recorded, so only the one removed separates the
    # baseline from the report (#1005). The other dimensions are still decided.
    report = _reached_by(run, tmp_path)
    summary = report.to_dict()
    del summary["metric_semantics"][definition]
    if definition == "sampled_score_estimator":
        # Simulate a pre-0.15 sampled baseline where accuracy was sampled.
        summary["quality"]["sampled_dimensions"] = ["accuracy"]
        # That release wrote no diagnostic label, so its sampling reached the score.
        summary["quality"].pop("diagnostic_sampled_dimensions", None)
    result = report.check(
        baseline=dp.ProfileReport.from_dict(summary),
        max_quality_score_drop=0,
        max_dimension_score_drops={reads: 0, other: 0, "completeness": 0},
    )
    unevaluated = {"reason": "definition_not_comparable", "definition": definition}
    assert _find(result, "max_quality_score_drop").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", reads).reason == unevaluated
    assert _find(result, "max_dimension_score_drop", other).status == "passed"
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"


@pytest.mark.parametrize(
    ("definition", "run"), [("outlier_units", "clean"), ("outlier_spread", "flat")]
)
def test_an_outlier_definition_holds_no_score_open_now_outliers_are_unscored(
    definition: str, run: str, tmp_path: Path
):
    # Outliers are reported, not scored, so a baseline without these
    # definitions decides every score; a baseline that scored outliers lacks
    # `accuracy_scoring`, which holds those scores open itself.
    report = _reached_by(run, tmp_path)
    summary = report.to_dict()
    del summary["metric_semantics"][definition]
    result = report.check(
        baseline=dp.ProfileReport.from_dict(summary),
        max_quality_score_drop=0,
        max_dimension_score_drops={"accuracy": 0},
    )
    for check in result.checks:
        assert check.status == "passed", (definition, check)


@pytest.mark.parametrize(
    "definition",
    [
        "json_number_reading",
        "sampled_score_estimator",
        "outlier_spread",
        "date_forms",
        "value_facts",
    ],
)
def test_a_definition_no_run_can_reach_does_not_hold_a_score_open(definition: str):
    # A frame read in full, whose numeric columns all have spread: neither side
    # holds a JSON number, scores a sample or tests a column whose quartiles
    # coincide, so a baseline without these definitions decides every score
    # that reads them (#1317).
    report = dp.profile({"id": [1, 2, 3, 4], "age": [10, 20, 30, 40]})
    summary = report.to_dict()
    del summary["metric_semantics"][definition]
    result = report.check(
        baseline=dp.ProfileReport.from_dict(summary),
        max_quality_score_drop=0,
        max_dimension_score_drops=dict.fromkeys(
            ("completeness", "consistency", "uniqueness", "accuracy", "precision"), 0
        ),
    )
    held = [
        check.to_dict()
        for check in result.checks
        if (check.reason or {}).get("reason") == "definition_not_comparable"
    ]
    assert not held, held
    assert _find(result, "max_dimension_score_drop", "accuracy").status == "passed"


def test_a_0_14_baseline_reaches_date_forms_where_a_minute_datetime_may_be_read():
    # `minute_datetimes` reads a slash date with hours and minutes as order
    # evidence, which `spaced_iso_datetimes` read as text, and the mixed slash
    # order count reads it in any column (#1451), a numeric one whose values
    # include text too. `single_digit_dates` types `1/2/2024` (8 characters) as
    # a date. Year-month dates lower that threshold to 7 characters
    # (#815).
    slash = ["13/2/2026 10:30", "2/13/2026 10:30"]
    cases = (
        (["ok", "fail", "x" * 6], False),
        (["ok", "fail", "x" * 8], True),
        ([*slash, "abc", "def"], True),
        (["1.5"] * 11 + slash, True),
        (["1.5"] * 13, False),
    )
    for values, held in cases:
        report = dp.profile({"v": values})
        summary = report.to_dict()
        summary["metric_semantics"]["date_forms"] = "spaced_iso_datetimes"
        result = report.check(
            baseline=dp.ProfileReport.from_dict(summary),
            max_dimension_score_drops={"consistency": 0},
        )
        reason = _find(result, "max_dimension_score_drop", "consistency").reason
        assert (reason is not None) == held, (values, reason)


def test_year_month_date_forms_reach_text_from_seven_characters_and_mixed_typed_columns():
    cases = (
        (["ok", "123456"], False),
        (["ok", "123456x"], True),
        (["1.5"] * 11 + ["2024-01", "2024-01-02"], True),
        (["1.5"] * 11, False),
    )
    wrong = []
    for values, held in cases:
        report = dp.profile({"v": values})
        summary = report.to_dict()
        summary["metric_semantics"]["date_forms"] = "month_name_dates"
        result = report.check(
            baseline=dp.ProfileReport.from_dict(summary),
            max_dimension_score_drops={"consistency": 0},
        )
        reason = _find(result, "max_dimension_score_drop", "consistency").reason
        expected = (
            {"reason": "definition_not_comparable", "definition": "date_forms"} if held else None
        )
        if reason != expected:
            wrong.append(f"{values}: {reason}")
    assert not wrong, "\n".join(wrong)


def test_year_month_fingerprints_compare_only_unaffected_columns():
    report = dp.profile({"Date": ["2026-08", "2026-09"], "id": [1, 2]})
    summary = report.to_dict()
    summary["metric_semantics"]["date_forms"] = "month_name_dates"
    result = report.check(
        baseline=dp.ProfileReport.from_dict(summary), forbid_value_changes=["Date", "id"]
    )
    checks = {c.column: c for c in result.checks}
    assert checks["Date"].reason == {
        "reason": "definition_not_comparable",
        "definition": "date_forms",
    }
    assert checks["id"].status == "passed"


def test_short_text_does_not_reach_date_forms():
    # A text column whose longest value is shorter than any spaced datetime
    # `date_forms` reads differently holds none, so a baseline without the
    # definition decides consistency. One long value holds it open (#1340).
    for codes, held in ((["ok", "fail", "ok"], False), (["ok", "fail", "x" * 20], True)):
        report = dp.profile({"id": [1, 2, 3], "status": codes})
        summary = report.to_dict()
        del summary["metric_semantics"]["date_forms"]
        result = report.check(
            baseline=dp.ProfileReport.from_dict(summary),
            max_dimension_score_drops={"consistency": 0},
        )
        reason = _find(result, "max_dimension_score_drop", "consistency").reason
        assert (reason is not None) == held, (codes, reason)


def test_a_numeric_column_holding_a_datetime_reaches_date_forms_with_or_without_a_hint(
    tmp_path: Path,
):
    # Timeliness parses a column named by `temporal_columns` whatever its type:
    # a float column holding one spaced datetime with a fraction moves it
    # (#1340 review). Under `minute_datetimes` the column is reached without
    # the hint too, since a value in it that is not a number may be slash order
    # evidence (#815).
    path = tmp_path / "readings.csv"
    readings = "".join(f"{i}.5\n" for i in range(1, 10))
    path.write_text(f"reading\n{readings}2026-06-01 12:00:00.5\n")
    for temporal, held in ((None, True), (["reading"], True)):
        report = dp.profile(str(path), temporal_columns=temporal)
        summary = report.to_dict()
        del summary["metric_semantics"]["date_forms"]
        result = report.check(
            baseline=dp.ProfileReport.from_dict(summary),
            max_dimension_score_drops={"consistency": 0},
        )
        reason = _find(result, "max_dimension_score_drop", "consistency").reason
        assert (reason is not None) == held, (temporal, reason)


def test_partial_evidence_on_either_side_is_unevaluated_under_full_source_only(tmp_path: Path):
    path = tmp_path / "rows.csv"
    path.write_text("id,amount\n" + "".join(f"{i},{i * 2}\n" for i in range(200)))
    exact = dp.profile(str(path))
    truncated = dp.profile(str(path), max_rows=50)
    policy: dict[str, Any] = {
        "max_dimension_score_drops": {"completeness": 100},
        "max_null_percentage_increase": 0,
    }

    for report, baseline in ((truncated, exact), (exact, truncated)):
        result = report.check(baseline=baseline, **policy)
        for check in result.checks:
            assert check.reason == {"reason": "evidence_incomplete", "gap": "truncated"}
        assert result.verdict == "inconclusive"
        assert report.check(baseline=baseline, scope="observed", **policy).verdict == "pass"


@pytest.mark.parametrize("definition", ["sampled_score_estimator", "outlier_spread"])
def test_a_truncated_scan_scored_in_full_does_not_reach_the_sample_definitions(
    definition: str, tmp_path: Path
):
    # A scan that stopped after 50 rows, each score over every value it read:
    # under the observed scope, a baseline without the definition decides the
    # scores that read it. How much of the source the scan read does not
    # decide whether those definitions move them (#1317).
    path = tmp_path / "rows.csv"
    path.write_text("id,age\n" + "".join(f"{i},{10 + i % 80}\n" for i in range(200)))
    truncated = dp.profile(str(path), max_rows=50)
    summary = truncated.to_dict()
    del summary["metric_semantics"][definition]
    result = truncated.check(
        baseline=dp.ProfileReport.from_dict(summary),
        scope="observed",
        max_quality_score_drop=0,
        max_dimension_score_drops={"accuracy": 0, "consistency": 0},
    )
    assert [check.status for check in result.checks] == ["passed"] * 3, [
        check.to_dict() for check in result.checks
    ]


def test_a_saved_baseline_gives_the_verdict_the_live_one_does(tmp_path: Path):
    baseline = dp.profile(WITH_NULLS)
    report = dp.profile(CLEAN)
    policy: dict[str, Any] = {
        **DRIFT,
        "max_dimension_score_drops": {"completeness": 0, "uniqueness": 0},
    }
    live = report.check(baseline=baseline, **policy).to_dict()

    saved = tmp_path / "baseline.json"
    baseline.save(saved)
    assert report.check(baseline=dp.ProfileReport.load(saved), **policy).to_dict() == live

    flat = report.check(baseline=dp.ProfileReport.from_dict(baseline.to_dict()), **policy)
    document = flat.to_dict()
    # A flat summary records neither identity field.
    assert document["baseline"]["reports"]["a"]["id"] is None
    document["baseline"]["reports"]["a"]["id"] = _id(baseline)
    document["baseline"]["reports"]["a"]["timestamp"] = live["baseline"]["reports"]["a"][
        "timestamp"
    ]
    assert document == live


def test_the_document_keeps_the_absolute_shape_and_adds_the_baseline():
    report = dp.profile(CLEAN)
    absolute = report.check(min_rows=1)
    assert absolute.baseline is None
    assert "baseline" not in absolute.to_dict()
    assert "baseline" not in absolute.to_dict()["checks"][0]

    relative = report.check(baseline=report, **DRIFT)
    document = relative.to_dict()
    assert json.loads(relative.to_json()) == document
    assert list(document) == [
        "schema_version",
        "verdict",
        "scope",
        "evidence",
        "checks",
        "baseline",
        "generator",
        "source_identity",
    ]
    assert document["baseline"]["schema"] == {
        "added": [],
        "removed": [],
        "common": ["id", "amount"],
    }
    # A permitted drop of zero is 0.0, not -0.0.
    assert json.dumps(document["checks"][0]["expected"]) == (
        '{"comparison": "change_at_least", "value": 0.0}'
    )
    # The completeness rule, which is decided.
    assert list(document["checks"][1]) == [
        "code",
        "dimension",
        "expected",
        "observed",
        "scope",
        "evidence",
        "baseline",
        "status",
        "message",
    ]


def test_the_overall_score_needs_the_same_assessed_dimensions():
    # Same column, but only the dated side has anything for timeliness.
    undated = dp.profile({"d": ["abc", "xyz"]})
    dated = dp.profile({"d": ["2026-01-01", "2026-01-02"]})
    result = dated.check(baseline=undated, max_quality_score_drop=100)
    assert result.checks[0].reason == {"reason": "dimensions_changed"}


def test_order_and_pairing_the_reports_cannot_show_are_not_assumed_the_same():
    keys = {"a": [1, 2, 3], "b": [1, 1, 2]}
    policy: dict[str, Any] = {"max_dimension_score_drops": {"uniqueness": 100}}

    # The first identifier present is the uniqueness key, so order matters.
    reordered = dp.profile(keys, identifier_columns=["b", "a"]).check(
        baseline=dp.profile(keys, identifier_columns=["a", "b"]), **policy
    )
    assert reordered.checks[0].reason == {
        "reason": "setting_changed",
        "setting": "identifier_columns",
    }
    same = dp.profile(keys, identifier_columns=["a", "b"]).check(
        baseline=dp.profile(keys, identifier_columns=["a", "b"]), **policy
    )
    assert same.checks[0].status == "passed"

    # A report records the pairing itself from 0.14 (#1029);
    # test_temporal_pairs_record.py covers pairs that differ and a baseline
    # written before, which recorded only the columns the pairs named.
    dates = {"start": ["2026-01-01", "2026-01-03"], "end": ["2026-01-02", "2026-01-04"]}
    policy = {"max_dimension_score_drops": {"timeliness": 100}}
    paired = dp.profile(dates, temporal_pairs=[("start", "end")])
    assert paired.check(baseline=paired, **policy).checks[0].status == "passed"
    unpaired = dp.profile(dates)
    assert unpaired.check(baseline=unpaired, **policy).checks[0].status == "passed"

    # Validity reads the pattern locale, which both reports record (#1010);
    # test_pattern_locale_record.py covers a locale that differs.
    emails = dp.profile({"email": ["a@example.com", "b@example.com"]})
    result = emails.check(baseline=emails, max_dimension_score_drops={"validity": 100})
    assert result.checks[0].status == "passed"


def test_an_allowance_is_compared_at_the_serialized_precision():
    # One null in 10,000 values is a change of exactly 0.01 points.
    values = list(range(10_000))
    baseline = dp.profile({"v": values})
    with_null = dp.profile({"v": [None, *values[1:]]})

    def decide(points: float) -> list[dp.QualityCheck]:
        return list(
            with_null.check(
                baseline=baseline,
                max_dimension_score_drops={"completeness": points},
                max_null_percentage_increase={"v": points},
            ).checks
        )

    # 0.006 serializes as 0.01, the change it is compared with; completeness
    # drops by the same 0.01.
    for check in decide(0.006):
        assert check.status == "passed", check.to_dict()
        assert check.baseline is not None
        assert abs(check.baseline["change"]) == 0.01
        assert abs(check.expected["value"]) == 0.01
    for check in decide(0.004):
        assert check.status == "failed", check.to_dict()
        assert abs(check.expected["value"]) == 0.0


BEFORE = {"id": [1, 2], "amount": [10, 20], "code": ["a", "b"], "gone": ["x", "y"]}
AFTER = {"id": [1, 2], "amount": ["x1", "y2"], "code": [None, None], "new": ["z", "w"]}


def _listed(result) -> list[dict[str, Any]]:
    assert result.baseline is not None
    return result.baseline["diagnostics"]


def _diagnostics(result):
    return [(item["code"], item["column"]) for item in _listed(result)]


def test_a_schema_change_is_a_diagnostic_and_moves_no_verdict(tmp_path: Path):
    baseline = dp.profile(BEFORE)
    report = dp.profile(AFTER)
    policy: dict[str, Any] = {"max_null_percentage_increase": {"id": 0}}
    result = report.check(baseline=baseline, **policy)

    assert result.verdict == "pass", result.to_dict()
    assert _diagnostics(result) == [
        ("column_type_changed", "amount"),
        ("column_all_null", "code"),
        ("column_removed", "gone"),
        ("column_added", "new"),
    ]
    assert _listed(result)[0] == {
        "code": "column_type_changed",
        "column": "amount",
        "data_type": {"a": "integer", "b": "string"},
        "message": "this column holds values on both sides, and its inferred type differs",
    }
    assert list(_listed(result)[1]) == ["code", "column", "message"]
    assert _listed(report.check(baseline=report, **policy)) == []

    # Saved, or flattened to a summary, the baseline gives the same ones.
    saved = tmp_path / "baseline.json"
    baseline.save(saved)
    loaded = dp.ProfileReport.load(saved)
    flat = dp.ProfileReport.from_dict(baseline.to_dict())
    for other in (loaded, flat):
        assert _listed(report.check(baseline=other, **policy)) == _listed(result)


def test_an_all_null_side_establishes_no_type():
    empty = dp.profile({"id": [1, 2], "v": [None, None]})
    dated = dp.profile({"id": [1, 2], "v": ["2026-01-01", "2026-01-02"]})
    assert _diagnostics(dated.check(baseline=empty, **DRIFT)) == []
    assert _diagnostics(empty.check(baseline=dated, **DRIFT)) == [("column_all_null", "v")]


def test_a_0_11_summary_baseline_reports_schema_changes():
    # 0.11 did not record `null_tokens`, so column presence (`column_added`)
    # still reports while vocabulary-dependent drift (`column_all_null` and
    # `column_type_changed`) is withheld (#846). Raw side types stay readable
    # on `compare()`.
    legacy = dp.ProfileReport.from_dict(
        json.loads((FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text("utf-8"))
    )
    emptied = dp.profile({"city": [None, None], "extra": [1, 2]})
    assert _diagnostics(emptied.check(baseline=legacy, max_null_percentage_increase=100)) == [
        ("column_added", "extra"),
    ]
    retyped = dp.profile({"city": [1, 2]})
    result = retyped.check(baseline=legacy, max_null_percentage_increase=100)
    assert _diagnostics(result) == []
    delta_city = legacy.compare(retyped)["columns"]["city"]
    assert (delta_city["data_type_a"], delta_city["data_type_b"]) == ("string", "integer")


def test_a_type_change_the_identifier_hint_explains_names_the_hint():
    data = {"id": [1, 2], "n": [5, 6]}
    plain = dp.profile(data)
    hinted = dp.profile(data, identifier_columns=["id"])
    result = hinted.check(baseline=plain, max_null_percentage_increase={"n": 0})

    assert result.verdict == "pass"
    [retyped] = _listed(result)
    assert retyped["data_type"] == {"a": "integer", "b": "identifier"}
    assert (retyped["reason"], retyped["setting"]) == ("setting_changed", "identifier_columns")
    # A data-driven change carries no reason.
    assert "reason" not in _listed(dp.profile(AFTER).check(baseline=dp.profile(BEFORE), **DRIFT))[0]


def test_a_change_rule_without_a_baseline_says_how_to_pass_one():
    report = dp.profile(CLEAN)
    with pytest.raises(ValueError) as caught:
        report.check(max_quality_score_drop=5)
    message = str(caught.value)
    assert "needs a baseline report to compare against" in message
    assert message.endswith(": pass baseline=ProfileReport.load('baseline.json')")
    # Other policy errors keep their own text.
    with pytest.raises(ValueError, match="states no requirement") as other:
        report.check()
    assert "baseline=" not in str(other.value)


def test_0_14_baseline_with_sampled_consistency_precision_is_definition_not_comparable(
    tmp_path: Path,
):
    path = tmp_path / "precision_drift.csv"
    path.write_text(
        "id,amount\n"
        + "".join(f"{row},{'12.3456' if row >= 11_000 else '12.34'}\n" for row in range(12_000)),
        encoding="utf-8",
    )
    report = dp.profile(str(path))
    baseline = report.to_dict()
    del baseline["metric_semantics"]["value_facts"]
    baseline["quality"]["exact_dimensions"] = ["completeness", "duplicate_rows"]
    baseline["quality"]["sampled_dimensions"] = [
        "consistency",
        "accuracy",
        "validity",
        "precision",
    ]
    baseline["quality"]["dimension_scores"]["precision"] = 100.0
    baseline["quality"]["overall_score"] = 100.0

    result = report.check(
        baseline=dp.ProfileReport.from_dict(baseline),
        max_quality_score_drop=0,
        max_dimension_score_drops={"consistency": 0, "precision": 0, "completeness": 0},
    )
    unevaluated = {"reason": "definition_not_comparable", "definition": "value_facts"}
    assert _find(result, "max_quality_score_drop").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "consistency").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "precision").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"


def test_0_14_baseline_with_sampled_accuracy_is_definition_not_comparable(tmp_path: Path):
    path = tmp_path / "accuracy_drift.csv"
    path.write_text(
        "id,customer_age\n"
        + "".join(f"{row},{-5 if row >= 11_000 else 30}\n" for row in range(12_000)),
        encoding="utf-8",
    )
    report = dp.profile(str(path))
    baseline = report.to_dict()
    del baseline["metric_semantics"]["value_facts"]
    baseline["quality"]["exact_dimensions"] = [
        "completeness",
        "consistency",
        "duplicate_rows",
        "precision",
    ]
    baseline["quality"]["sampled_dimensions"] = ["accuracy", "validity"]
    baseline["quality"]["dimension_scores"]["accuracy"] = 100.0
    baseline["quality"]["overall_score"] = 100.0

    result = report.check(
        baseline=dp.ProfileReport.from_dict(baseline),
        max_quality_score_drop=0,
        max_dimension_score_drops={
            "accuracy": 0,
            "consistency": 0,
            "completeness": 0,
        },
    )
    unevaluated = {"reason": "definition_not_comparable", "definition": "value_facts"}
    assert _find(result, "max_quality_score_drop").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "accuracy").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"


def test_0_14_baseline_with_timeliness_is_definition_not_comparable(tmp_path: Path):
    path = tmp_path / "timeliness_drift.csv"
    rows = ["id,start_date,end_date\n", "0,,2024-02-01\n"]
    rows += [
        f"{row},{'2029-01-01' if row >= 11_000 else '2024-01-01'},"
        f"{'2024-01-01' if row >= 11_000 else '2024-02-01'}\n"
        for row in range(1, 12_000)
    ]
    path.write_text("".join(rows), encoding="utf-8")
    report = dp.profile(str(path), reference_date="2024-06-01")
    baseline = report.to_dict()
    del baseline["metric_semantics"]["value_facts"]
    baseline["quality"]["exact_dimensions"] = [
        "completeness",
        "consistency",
        "duplicate_rows",
        "precision",
    ]
    baseline["quality"]["sampled_dimensions"] = ["accuracy", "timeliness", "validity"]
    baseline["quality"]["dimension_scores"]["timeliness"] = 100.0
    baseline["quality"]["overall_score"] = 100.0

    result = report.check(
        baseline=dp.ProfileReport.from_dict(baseline),
        max_quality_score_drop=0,
        max_dimension_score_drops={
            "timeliness": 0,
            "consistency": 0,
            "completeness": 0,
        },
    )
    unevaluated = {"reason": "definition_not_comparable", "definition": "value_facts"}
    assert _find(result, "max_quality_score_drop").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "timeliness").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"


def test_0_14_baseline_with_sampled_validity_is_definition_not_comparable(tmp_path: Path):
    path = tmp_path / "sampled_bounds.csv"
    rows = ["amount,email,note\n"]
    rows += [
        f"{10_000 + row if row % 100 == 0 else 10 + (row % 50)},"
        f"{'bad' if row % 50 == 0 else f'u{row}@example.com'},note_{row}\n"
        for row in range(12_000)
    ]
    path.write_text("".join(rows), encoding="utf-8")
    report = dp.profile(str(path))
    baseline = report.to_dict()
    del baseline["metric_semantics"]["value_facts"]
    baseline["quality"]["sampled_dimensions"] = ["accuracy", "validity"]
    baseline["quality"]["exact_dimensions"] = [
        dimension
        for dimension in baseline["quality"]["exact_dimensions"]
        if dimension != "validity"
    ]
    baseline["quality"]["dimension_scores"]["accuracy"] = 100.0
    baseline["quality"]["dimension_scores"]["validity"] = 100.0
    baseline["quality"]["overall_score"] = 100.0

    result = report.check(
        baseline=dp.ProfileReport.from_dict(baseline),
        max_quality_score_drop=0,
        max_dimension_score_drops={
            "accuracy": 0,
            "validity": 0,
            "completeness": 0,
            "consistency": 0,
        },
    )
    unevaluated = {"reason": "definition_not_comparable", "definition": "value_facts"}
    assert _find(result, "max_quality_score_drop").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "accuracy").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "validity").reason == unevaluated
    assert _find(result, "max_dimension_score_drop", "completeness").status == "passed"
    assert _find(result, "max_dimension_score_drop", "consistency").status == "passed"
