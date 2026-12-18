"""Two-digit calendar years across input routes and report dialects (#815)."""

import importlib.util
import json
from datetime import date

import dataprof as dp
from _profile_routes import NAME, _routes

REFERENCE = "2068-01-04"
DATES = (
    (["01/01/68", "01/01/69"], "1969-01-01", "2068-01-01", "assumed_day_first"),
    (["15/01/24", "1/5/24"], "2024-01-15", "2024-05-01", "day_first"),
    (["1/15/24", "1/5/24"], "2024-01-05", "2024-01-15", "month_first"),
    (["15-01-24", "16-01-24"], "2024-01-15", "2024-01-16", None),
    (["15.01.24", "16.01.24"], "2024-01-15", "2024-01-16", None),
    (["15/01/24 10:30", "29/02/24 9:05"], "2024-01-15", "2024-02-29", "day_first"),
    (["15.01.24 10:30:00", "16-01-24 8:05"], "2024-01-15", "2024-01-16", None),
    (["15 Jan 24", "Jan 16, 24"], "2024-01-15", "2024-01-16", None),
    (["15-Jan-24", "16 gennaio 24"], "2024-01-15", "2024-01-16", None),
    (["15. März 24", "16 février 24"], "2024-02-16", "2024-03-15", None),
)
TEXT = (
    ["13/2/5", "13/02/026"],
    ["1.10.12", "4-12-10"],
    ["09/26", "Sep 26"],
    ["15.01.24.", "15-01-24-"],
    ["31/02/24", "29/02/23"],
    ["Mon 15 Jan 24", "Tue, 16 Jan 24"],
)


def test_two_digit_years_on_every_route(tmp_path):
    routes = _routes(tmp_path, reference_date=REFERENCE)
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        for dtype in ("object", "string"):
            routes[f"pandas_{dtype}"] = lambda label, values, dtype=dtype: dp.profile(
                pd.DataFrame({NAME: pd.Series(values, dtype=dtype)}), reference_date=REFERENCE
            )
    wrong = []
    for route, profile in routes.items():
        for index, (values, first, last, order) in enumerate(DATES):
            report = profile(f"dates{index}", values)
            flat = report.to_dict()
            for payload, key, kind in (
                (flat, "columns", "date"),
                (json.loads(report.to_json()), "column_profiles", "Date"),
            ):
                col = payload[key][0]
                stats = col.get("stats") or {}
                stats = stats.get("DateTime", stats)
                observed = (
                    col["data_type"],
                    stats.get("min_datetime"),
                    stats.get("max_datetime"),
                    stats.get("slash_date_order"),
                    payload["metric_semantics"]["date_forms"],
                )
                if observed != (kind, first, last, order, "two_digit_years"):
                    wrong.append(f"{route} {values} {key} {observed}")
            if flat["columns"][0]["type_homogeneity"]["date"] != 2:
                wrong.append(f"{route} {values} homogeneity")
            age = (date.fromisoformat(REFERENCE) - date.fromisoformat(last)).days
            for version in (report, dp.ProfileReport.from_json(report.to_json())):
                check = version.check(max_date_age={NAME: 3}).checks[0]
                if (check.status, check.observed) != ("passed" if age <= 3 else "failed", age):
                    wrong.append(f"{route} {values} {check}")
        for index, cells in enumerate(TEXT):
            col = profile(f"codes{index}", cells).to_dict()["columns"][0]
            if col["data_type"] != "string" or col["type_homogeneity"]["date"]:
                wrong.append(f"{route} {cells} {col}")
    assert not wrong, "\n".join(wrong)


def test_short_slash_order_and_format_counts():
    for cells in (
        ["13/02/26", "02/13/26", "14/03/26", "03/15/26"],
        ["15/01/24", "15/01/2024", "16/01/24", "16/01/2024"],
    ):
        quality = dp.profile({NAME: cells}).to_dict()["quality"]
        assert quality["consistency"]["format_violations"] == 2


def test_month_first_fingerprints_and_temporal_hint():
    def fingerprint(values):
        report = dp.profile({NAME: values}, temporal_columns=[NAME], reference_date="2024-01-18")
        assert report.check(max_date_age={NAME: 3}).checks[0].status == "passed"
        return report.to_dict()["columns"][0]["fingerprint"]

    expected = fingerprint(["2024-01-15", "2024-01-05"])
    assert expected and fingerprint(["1/15/24", "1/5/24"]) == expected
