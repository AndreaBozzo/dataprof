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
