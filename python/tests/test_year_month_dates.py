"""Year-month inference, date statistics and freshness across input routes (#815)."""

import importlib.util
import json

import dataprof as dp
from _profile_routes import NAME, _routes

MONTHS = (
    ["2026-08", "2026-09"],
    ["2026/08", "2026/09"],
    ["08/2026", "09/2026"],
    ["08-2026", "09-2026"],
    ["Aug-2026", "Sep-2026"],
    ["Aug 2026", "September 2026"],
    ["agosto 2026", "SETTEMBRE 2026"],
    ["August 2026", "Sept. 2026"],
    ["AOÛT 2026", "septembre 2026"],
)


def test_year_month_dates_on_every_route(tmp_path):
    options = {"reference_date": "2026-09-04"}
    routes = _routes(tmp_path, **options)
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        for dtype in ("object", "string"):
            routes[f"pandas_{dtype}"] = lambda label, values, dtype=dtype: dp.profile(
                pd.DataFrame({NAME: pd.Series(values, dtype=dtype)}), reference_date="2026-09-04"
            )
    wrong = []
    for route, profile in routes.items():
        for index, values in enumerate(MONTHS):
            report = profile(f"months{index}", values)
            flat = report.to_dict()
            doc = json.loads(report.to_json())
            for dialect, payload, key in (
                ("flat", flat, "columns"),
                ("document", doc, "column_profiles"),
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
                expected_type = "date" if dialect == "flat" else "Date"
                if observed != (
                    expected_type,
                    "2026-08-01",
                    "2026-09-01",
                    None,
                    "year_month_dates",
                ):
                    wrong.append(f"{route} {values} {dialect}: {observed}")
            for version in (report, dp.ProfileReport.from_json(report.to_json())):
                checks = version.check(max_date_age={NAME: 3}, max_date_gap={NAME: 31}).checks
                observed_checks = [(c.status, c.observed) for c in checks]
                if observed_checks != [("passed", 3), ("passed", 31)]:
                    wrong.append(f"{route} {values}: {observed_checks}")
        for index, values in enumerate(
            (["2019-20", "2026-13"], ["2026-9", "9/2026"], ["2026-09-", "09/2026/"])
        ):
            col = profile(f"codes{index}", values).to_dict()["columns"][0]
            if col["data_type"] != "string" or col["type_homogeneity"]["date"]:
                wrong.append(f"{route} {values}: {col}")
    assert not wrong, "\n".join(wrong)


def test_monthly_feed_age_starts_on_the_first():
    end = 2026 * 12 + 8
    values = [f"{i // 12}-{i % 12 + 1:02}" for i in range(end - 822, end + 1)]
    for reference, status, age in [("2026-09-04", "passed", 3), ("2026-09-05", "failed", 4)]:
        report = dp.profile({"Date": values}, reference_date=reference, temporal_columns=["Date"])
        check = report.check(max_date_age={"Date": 3}).checks[0]
        assert (check.status, check.observed) == (status, age)


def test_year_month_is_one_format_distinct_from_full_dates():
    report = dp.profile({"Date": ["2026-09", "10/2026", "Nov 2026", "2026-09-15"]})
    consistency = report.to_dict()["quality"]["consistency"]
    failures = {c["component"]: c["failing"] for c in consistency["contributions"]}
    assert failures["mixed_date_formats"] == 1
    assert consistency["format_violations"] == 1
