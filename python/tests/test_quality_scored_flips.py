"""Guards for quality step 4 (`scored` flips and column restrictions).

Rust twin: `tests/quality_scored_flips.rs`.
"""

from __future__ import annotations

import json

import dataprof as dp

REFERENCE = "2026-11-22"


def _historical_hire_date_csv() -> bytes:
    rows = [f"{i},name{i},2019-{1 + i % 12:02d}-{1 + i % 28:02d}" for i in range(1_000)]
    return ("id,name,hire_date\n" + "\n".join(rows) + "\n").encode()


def test_timeliness_staleness_counts_only_on_declared_temporal_columns() -> None:
    data = _historical_hire_date_csv()

    # Inferred date column (cases.py: "healthy, historical hire_date"): no staleness penalty.
    inferred = dp.profile(data, format="csv", reference_date=REFERENCE)
    assert inferred.quality is not None
    assert inferred.quality.dimension_scores()["timeliness"] == 100.0
    assert inferred.quality.timeliness is not None
    assert inferred.quality.timeliness["stale_data_ratio"] == 0.0
    contribs = inferred.quality.contributions("timeliness")
    assert contribs is not None
    assert not any(c.component == "stale_dates" for c in contribs)
    assert any(
        c.component == "future_dates" and c.checked == 1_000 and c.failing == 0 and c.scored
        for c in contribs
    )
    assert (inferred.metric_semantics or {}).get("timeliness_staleness") == "declared_only"
    assert "stale_dates" not in inferred.explain("timeliness")

    # Declaring `hire_date` in `temporal_columns` enables staleness checking.
    declared = dp.profile(
        data,
        format="csv",
        temporal_columns=["hire_date"],
        reference_date=REFERENCE,
    )
    assert declared.quality is not None
    assert declared.quality.dimension_scores()["timeliness"] == 0.0
    assert declared.quality.timeliness is not None
    assert declared.quality.timeliness["stale_data_ratio"] == 100.0
    d_contribs = declared.quality.contributions("timeliness")
    assert d_contribs is not None
    stale = [c for c in d_contribs if c.component == "stale_dates" and c.column == "hire_date"]
    assert len(stale) == 1
    assert (stale[0].checked, stale[0].failing, stale[0].scored) == (1_000, 1_000, True)
    assert "hire_date, 1000 of 1000 dates older than 5 years" in declared.explain("timeliness")

    # Future dates and ordering still apply to inferred date columns.
    ordering_csv = (
        b"start_date,end_date\n"
        b"2024-01-10,2024-01-20\n"
        b"2024-02-10,2024-02-20\n"
        b"2024-03-10,2024-03-01\n"
        b"2029-01-01,2029-01-10\n"
    )
    ordering_report = dp.profile(ordering_csv, format="csv", reference_date=REFERENCE)
    assert ordering_report.quality is not None
    assert ordering_report.quality.timeliness is not None
    assert ordering_report.quality.timeliness["future_dates_count"] == 2
    assert ordering_report.quality.timeliness["temporal_violations"] == 1
    assert ordering_report.quality.timeliness["stale_data_ratio"] == 0.0
    timeliness_score = ordering_report.quality.dimension_scores()["timeliness"]
    assert timeliness_score is not None and timeliness_score < 100.0


def test_inferred_invalid_dates_move_to_consistency() -> None:
    csv_bytes = (
        b"observed_on\n"
        b"2024-01-01\n2024-02-02\n2024-03-03\n2024-04-04\n2024-05-05\n"
        b"2024-06-06\n2024-07-07\n2024-08-08\n2024-09-09\n2024-13-45\n"
    )
    report = dp.profile(csv_bytes, format="csv", reference_date=REFERENCE)
    assert report.quality is not None
    assert report.quality.timeliness is not None
    assert report.quality.timeliness["invalid_date_values"] == 0
    assert report.quality.dimension_scores()["timeliness"] == 100.0
    t_contribs = report.quality.contributions("timeliness") or []
    assert not any(c.component == "invalid_dates" for c in t_contribs)

    c_contribs = report.quality.contributions("consistency") or []
    invalid = [
        c for c in c_contribs if c.component == "invalid_dates" and c.column == "observed_on"
    ]
    assert len(invalid) == 1
    assert (invalid[0].checked, invalid[0].failing, invalid[0].scored) == (10, 1, True)
    assert report.quality.consistency is not None
    assert report.quality.consistency["format_violations"] == 1
    assert report.quality.dimension_scores()["consistency"] == 90.0
    assert "observed_on, 1 of 10 unparseable dates" in report.explain("consistency")


def test_timeliness_staleness_definition_guards_baseline_comparisons() -> None:
    current = dp.profile(_historical_hire_date_csv(), format="csv", reference_date=REFERENCE)
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("timeliness_staleness")
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"timeliness": 0.0, "consistency": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "timeliness"),
        ("max_dimension_score_drop", "consistency"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "timeliness_staleness",
        }


def test_precision_is_diagnostic_only_and_keeps_trailing_zeros() -> None:
    # cases.py "healthy reference" 2-decimal currency: 10.00, 11.10, 12.20 all have literal scale 2.
    currency_rows = [f"{i},{10 + i % 50}.{i % 100:02d}" for i in range(1_000)]
    currency = dp.profile(("id,amount\n" + "\n".join(currency_rows) + "\n").encode(), format="csv")
    assert currency.quality is not None
    assert currency.quality.dimension_scores()["precision"] is None
    assert "precision" not in currency.quality.assessed_dimensions()
    assert currency.quality.overall_quality_score() == 100.0
    assert currency.quality.precision is not None
    assert currency.quality.precision["decimal_places_consistency"] == 100.0
    assert currency.quality.precision["inconsistent_precision_values"] == 0
    contribs = currency.quality.contributions("precision")
    assert contribs is not None and len(contribs) == 1
    assert contribs[0].component == "decimal_scale"
    assert contribs[0].column == "amount"
    assert (contribs[0].checked, contribs[0].failing, contribs[0].scored) == (1_000, 0, False)
    assert contribs[0].rule == {"dominant_scale": 2}
    assert (currency.metric_semantics or {}).get("precision_scoring") == "diagnostic_literal_scale"

    # cases.py "healthy, varying decimals": diagnostic-only, does not deduct from overall score.
    varying_rows = [f"{i},{[1.5, 1.25, 1.125, 1.0, 1.3333][i % 5]}" for i in range(1_000)]
    varying = dp.profile(
        ("id,measurement\n" + "\n".join(varying_rows) + "\n").encode(), format="csv"
    )
    assert varying.quality is not None
    assert varying.quality.dimension_scores()["precision"] is None
    assert "precision" not in varying.quality.assessed_dimensions()
    assert varying.quality.overall_quality_score() == 100.0
    assert varying.quality.precision is not None
    assert varying.quality.precision["inconsistent_precision_values"] == 600
    v_contribs = varying.quality.contributions("precision")
    assert v_contribs is not None and len(v_contribs) == 1
    assert v_contribs[0].scored is False
    assert v_contribs[0].failing == 600

    # explain("precision") marks the dimension unscored and labels the entry unscored.
    explanation = varying.explain("precision")
    assert explanation.startswith("precision: unscored")
    assert "(unscored)" in explanation

    # Gate failure messages do not present unscored decimal_scale as a score deduction.
    varying_with_null = dp.profile(
        ("id,measurement\n0,\n" + "\n".join(varying_rows[1:]) + "\n").encode(),
        format="csv",
    )
    gate = varying_with_null.check(min_quality_score=100.0)
    assert gate.verdict == "fail"
    assert not any("decimal_scale" in v.message for v in gate.violations)


def test_precision_scoring_definition_guards_baseline_comparisons() -> None:
    rows = [f"{i},{10 + i % 50}.{i % 100:02d}" for i in range(100)]
    current = dp.profile(("id,amount\n" + "\n".join(rows) + "\n").encode(), format="csv")
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("precision_scoring")
    # Simulate a pre-0.15 report where precision was scored (no contributions, scored precision).
    legacy_doc["quality"]["metrics"]["precision"].pop("contributions")
    legacy_doc["quality"]["scores"]["dimension_scores"]["precision"] = 100.0
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"precision": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "precision"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "precision_scoring",
        }


def test_accuracy_outliers_are_diagnostic_only_and_rules_drive_score() -> None:
    # cases.py: "healthy, heavy-tailed amounts" — outliers reported, not deducted.
    heavy_rows = [
        f"{i},{500 + i}.00" if i % 10 == 0 else f"{i},{10 + i % 15}.{i % 100:02d}"
        for i in range(1_000)
    ]
    heavy = dp.profile(("id,amount\n" + "\n".join(heavy_rows) + "\n").encode(), format="csv")
    assert heavy.quality is not None
    assert heavy.quality.dimension_scores()["accuracy"] is None
    assert "accuracy" not in heavy.quality.assessed_dimensions()
    assert heavy.quality.overall_quality_score() == 100.0
    assert heavy.quality.accuracy is not None
    assert heavy.quality.accuracy["outlier_ratio"] > 0.0
    assert heavy.quality.accuracy["outlier_values_checked"] > 0
    contribs = heavy.quality.contributions("accuracy")
    assert contribs and all(c.component == "outliers" and not c.scored for c in contribs)
    assert (heavy.metric_semantics or {}).get("accuracy_scoring") == "rules_only"
    explanation = heavy.explain("accuracy")
    assert explanation.startswith("accuracy: unscored")
    assert "(unscored)" in explanation

    # cases.py: "corrupt, 20% negative age" — range rule scores 80.0.
    age_rows = [f"{i},{-1 - i % 10}" if i % 5 == 0 else f"{i},{20 + i % 60}" for i in range(1_000)]
    age_report = dp.profile(("id,age\n" + "\n".join(age_rows) + "\n").encode(), format="csv")
    assert age_report.quality is not None
    assert age_report.quality.dimension_scores()["accuracy"] == 80.0
    a_contribs = age_report.quality.contributions("accuracy") or []
    range_entries = [c for c in a_contribs if c.component == "range_rule" and c.column == "age"]
    assert len(range_entries) == 1
    assert (range_entries[0].checked, range_entries[0].failing, range_entries[0].scored) == (
        1_000,
        200,
        True,
    )
    assert all(not c.scored for c in a_contribs if c.component == "outliers")
    assert "age, 200 of 1000 values outside age range" in age_report.explain("accuracy")

    # Gate failure messages must not cite unscored outliers as a score deduction.
    heavy_with_null = dp.profile(
        ("id,amount\n0,\n" + "\n".join(heavy_rows[1:]) + "\n").encode(), format="csv"
    )
    gate = heavy_with_null.check(min_quality_score=100.0)
    assert gate.verdict == "fail"
    assert not any("outlier" in v.message for v in gate.violations)


def test_accuracy_scoring_definition_guards_baseline_comparisons() -> None:
    rows = [f"{i},{10_000 if i == 0 else 10 + i % 5}" for i in range(20)]
    current = dp.profile(("id,amount\n" + "\n".join(rows) + "\n").encode(), format="csv")
    legacy_doc = json.loads(current.to_json())
    legacy_doc["metric_semantics"].pop("accuracy_scoring")
    legacy_doc["quality"]["metrics"]["accuracy"].pop("contributions")
    legacy_doc["quality"]["scores"]["dimension_scores"]["accuracy"] = 95.0
    legacy = dp.ProfileReport.from_json(json.dumps(legacy_doc))

    gate = current.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"accuracy": 0.0},
    )
    by_key = {(c.code, c.dimension): c for c in gate.checks}
    for key in (
        ("max_quality_score_drop", None),
        ("max_dimension_score_drop", "accuracy"),
    ):
        check = by_key[key]
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "accuracy_scoring",
        }
