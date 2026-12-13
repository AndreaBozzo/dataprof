"""Exclusive date-column errors on every Python input route (#815)."""

import json
from pathlib import Path

import dataprof as dp
from _profile_routes import _routes
from test_month_name_dates import reports


def _check_routes(
    tmp_path: Path,
    name: str,
    values: list[str],
    type_failures: int,
    invalid: int,
    formats: tuple[int, int] | None,
    expected_score: float,
) -> None:
    wrong = []
    routes = _routes(tmp_path, reference_date="2026-12-31")
    all_reports = [(route, run(name, values)) for route, run in routes.items()]
    all_reports.extend(reports(values))
    expected_date_stats = None
    for route, report in all_reports:
        payload = report.to_dict()
        column = payload["columns"][0]
        canonical_dt = json.loads(report.to_json())["column_profiles"][0]["stats"]["DateTime"]
        if column.get("stats") != canonical_dt:
            wrong.append(
                f"[{route}] {name}: flat stats {column.get('stats')!r} != {canonical_dt!r}"
            )
        if expected_date_stats is None:
            expected_date_stats = column.get("stats")
        elif column.get("stats") != expected_date_stats:
            wrong.append(
                f"[{route}] {name}: flat stats {column.get('stats')!r} != {expected_date_stats!r}"
            )
        quality = payload["quality"]
        consistency = quality["consistency"]
        counts = {
            c["component"]: (c["checked"], c["failing"]) for c in consistency["contributions"]
        }
        got = (
            column["data_type"],
            column["invalid_count"],
            counts.get("type_mismatch"),
            counts.get("invalid_dates"),
            counts.get("mixed_date_formats"),
            consistency["format_violations"],
            consistency["encoding_issues"],
            quality["dimension_scores"]["consistency"],
        )
        expected = (
            "date",
            type_failures + invalid,
            (len(values), type_failures),
            (len(values) - type_failures, invalid),
            formats,
            invalid + (formats[1] if formats else 0),
            0,
            expected_score,
        )
        if got != expected:
            wrong.append(f"[{route}] {name}: {got}, expected {expected}")
    assert not wrong, "\n".join(wrong)


def test_malformed_iso_timestamps_fail_only_one_component(tmp_path):
    fixture = Path(__file__).parents[2] / "tests" / "fixtures" / "pattern_detection.json"
    values = json.loads(fixture.read_text(encoding="utf-8"))["complete_iso_datetime"][0]["values"]
    _check_routes(tmp_path, "complete_iso_datetime", values, 3, 2, None, 61.54)


def test_invalid_minority_format_does_not_fail_format_consistency(tmp_path):
    values = ["2026-01-02"] * 9 + ["99/99/2026"]
    _check_routes(tmp_path, "invalid_minority", values, 0, 1, (9, 0), 90.0)


def test_valid_minority_formats_and_non_date_punctuation_fail_once_each(tmp_path):
    values = ["2026-01-02"] * 8 + ["31/01/2026", "bad.,\ufffd"]
    _check_routes(tmp_path, "valid_minority", values, 1, 0, (9, 1), 80.0)


def test_the_date_forms_step_holds_score_rules_over_date_columns():
    """The change ships with month_name_dates and records no definition of its
    own: against a baseline from the grammar before it, the date_forms step holds
    the score rules over a date column and decides them over numbers."""
    wrong = []
    for values, held in ((["2026-01-02", "2026-01-03"], True), (["3", "5"], False)):
        report = dp.profile({"event": values})
        summary = report.to_dict()
        summary["metric_semantics"]["date_forms"] = "single_digit_dates"
        old = dp.ProfileReport.from_dict(summary)
        result = report.check(
            baseline=old,
            max_dimension_score_drops={"consistency": 0},
            max_quality_score_drop=0,
        )
        for check in result.checks:
            expected = (
                {"reason": "definition_not_comparable", "definition": "date_forms"}
                if held
                else None
            )
            if check.reason != expected or check.status != ("not_evaluated" if held else "passed"):
                wrong.append(f"{values}: {check.to_dict()}")
    assert not wrong, "\n".join(wrong)
