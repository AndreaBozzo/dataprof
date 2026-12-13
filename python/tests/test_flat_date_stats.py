"""Date statistics in the flat summary, flat loader, routes, and check CLI (#1526).

``tests/it/flat_date_stats.rs`` is the Rust twin.
"""

from __future__ import annotations

import copy
import datetime as dt
import importlib.util
import json
import re
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pytest
from _profile_routes import _routes
from dataprof._columns import column_to_dict
from dataprof._dataprof import analyze_file
from dataprof.check import __main__ as check_cli

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def report_schema_validator() -> Any:
    path = REPO_ROOT / "docs/schema/profile-report.v1.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def _column(doc: dict[str, Any], name: str) -> dict[str, Any]:
    return next(col for col in doc["columns"] if col["name"] == name)


def _canonical_dt(report: dp.ProfileReport, name: str) -> dict[str, Any]:
    canonical = json.loads(report.to_json())
    col = next(col for col in canonical["column_profiles"] if col["name"] == name)
    return col["stats"]["DateTime"]


def test_to_dict_carries_canonical_date_stats_and_roundtrips(
    tmp_path: Path, report_schema_validator: Any
) -> None:
    path = tmp_path / "dates.csv"
    path.write_text(
        "iso_day,ts,us_slash,amount\n"
        "2024-01-01,2024-01-01T08:00:00,01/02/2024,1\n"
        "2024-02-01,2024-02-01T23:00:00,12/31/2024,2\n",
        encoding="utf-8",
    )
    report = dp.profile(path)
    summary = report.to_dict()
    assert not list(report_schema_validator.iter_errors(summary))

    for col_name in ("iso_day", "ts", "us_slash"):
        assert _column(summary, col_name)["stats"] == _canonical_dt(report, col_name)

    iso_stats = _column(summary, "iso_day")["stats"]
    assert iso_stats["min_datetime"] == "2024-01-01"
    assert iso_stats["max_datetime"] == "2024-02-01"
    assert iso_stats["duration_days"] == 31.0
    assert iso_stats["largest_gap"] == {"days": 31, "from": "2024-01-01", "to": "2024-02-01"}
    assert "hour_distribution" not in iso_stats
    assert "slash_date_order" not in iso_stats
    assert _column(summary, "ts")["stats"]["hour_distribution"] == {"8": 1, "23": 1}
    assert _column(summary, "us_slash")["stats"]["slash_date_order"] == "month_first"

    # Flat loader round-trip preserves every field and accessor identically.
    restored = dp.ProfileReport.from_dict(copy.deepcopy(summary))
    assert restored.to_dict() == summary
    for col_name in ("iso_day", "ts", "us_slash"):
        live_col = report[col_name]
        saved_col = restored[col_name]
        for attr in (
            "min_datetime",
            "max_datetime",
            "duration_days",
            "year_distribution",
            "month_distribution",
            "day_of_week_distribution",
            "hour_distribution",
            "slash_date_order",
            "largest_gap",
        ):
            assert getattr(saved_col, attr) == getattr(live_col, attr), f"{col_name}.{attr}"

    # Internal _columns.column_to_dict matches report.to_dict() on native columns.
    raw = analyze_file(str(path), None)
    for raw_col, exported in zip(raw.column_profiles, summary["columns"], strict=True):
        assert column_to_dict(raw_col) == exported

    # Mutating returned date stat containers does not affect the report.
    for target in (report, restored):
        years = target["iso_day"].year_distribution
        assert years is not None
        years.clear()
        gap = target["iso_day"].largest_gap
        assert gap is not None
        gap.clear()
        assert target["iso_day"].year_distribution == {"2024": 2}
        assert target["iso_day"].largest_gap == {
            "days": 31,
            "from": "2024-01-01",
            "to": "2024-02-01",
        }


def test_flat_date_stats_match_across_every_input_route(tmp_path: Path) -> None:
    # 1. Calendar dates (no time of day -> no hour_distribution).
    date_values = ["2024-01-01", "2024-01-03", "2024-02-01"]
    date_reports: list[tuple[str, dp.ProfileReport]] = [
        (label, run("flat-dates", date_values)) for label, run in _routes(tmp_path).items()
    ]
    parsed_days = [dt.date.fromisoformat(v) for v in date_values]

    # 2. Timestamps (with time of day -> hour_distribution present).
    ts_values = ["2024-01-01T08:00:00", "2024-01-03T12:00:00", "2024-02-01T23:00:00"]
    ts_reports: list[tuple[str, dp.ProfileReport]] = [
        (label, run("flat-ts", ts_values)) for label, run in _routes(tmp_path).items()
    ]
    parsed_ts = [dt.datetime.fromisoformat(v) for v in ts_values]

    if importlib.util.find_spec("pyarrow") is not None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        date_table = pa.table({"event": pa.array(parsed_days, pa.date32())})
        date_reports.append(("arrow date32", dp.profile(date_table)))
        pq_date_path = tmp_path / "typed-dates.parquet"
        pq.write_table(date_table, pq_date_path)
        date_reports.append(("parquet date32", dp.profile(pq_date_path)))

        ts_table = pa.table({"event": pa.array(parsed_ts, pa.timestamp("us"))})
        ts_reports.append(("arrow timestamp", dp.profile(ts_table)))
        pq_ts_path = tmp_path / "typed-ts.parquet"
        pq.write_table(ts_table, pq_ts_path)
        ts_reports.append(("parquet timestamp", dp.profile(pq_ts_path)))

    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        ts_reports.append(
            ("pandas datetime64", dp.profile(pd.DataFrame({"event": pd.to_datetime(ts_values)})))
        )

    if importlib.util.find_spec("polars") is not None:
        import polars as pl

        date_reports.append(("polars date", dp.profile(pl.DataFrame({"event": parsed_days}))))
        ts_reports.append(("polars datetime", dp.profile(pl.DataFrame({"event": parsed_ts}))))

    wrong: list[str] = []
    for kind, group in (("dates", date_reports), ("timestamps", ts_reports)):
        expected = _canonical_dt(group[0][1], "event")
        for label, report in group:
            flat_stats = _column(report.to_dict(), "event").get("stats")
            canonical_stats = _canonical_dt(report, "event")
            if flat_stats != expected or flat_stats != canonical_stats:
                wrong.append(
                    f"[{kind}/{label}] flat={flat_stats!r}, "
                    f"canonical={canonical_stats!r}, want={expected!r}"
                )
    assert not wrong, "\n".join(wrong)


def test_flat_summary_json_baseline_decides_in_api_and_check_cli(tmp_path: Path) -> None:
    def write_csv(name: str, dates: list[str]) -> Path:
        path = tmp_path / name
        lines = ["published_at,x", *(f"{d},{i}" for i, d in enumerate(dates))]
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return path

    base_csv = write_csv("base.csv", ["2026-06-01", "2026-06-10"])
    later_csv = write_csv("later.csv", ["2026-06-01", "2026-06-15"])
    earlier_csv = write_csv("earlier.csv", ["2026-06-01", "2026-06-05"])

    flat_baseline_path = tmp_path / "flat-baseline.json"
    flat_baseline_path.write_text(json.dumps(dp.profile(base_csv).to_dict()), encoding="utf-8")

    # Python API: loaded flat summary baseline decides pass and fail.
    loaded_flat = dp.ProfileReport.load(flat_baseline_path)
    passed = dp.profile(later_csv).check(
        baseline=loaded_flat, forbid_date_regression=["published_at"]
    )
    assert passed.verdict == "pass"
    failed = dp.profile(earlier_csv).check(
        baseline=loaded_flat, forbid_date_regression=["published_at"]
    )
    assert failed.verdict == "fail"
    assert failed.checks[0].baseline is not None
    assert failed.checks[0].baseline["change"] == -5

    # Starter policy derived from a flat summary baseline includes forbid_date_regression.
    assert loaded_flat.starter_policy()["forbid_date_regression"] == ["published_at"]

    # CLI: python -m dataprof.check with saved flat summary baseline decides pass (0) and fail (1).
    assert (
        check_cli.main(
            [
                str(later_csv),
                "--baseline",
                str(flat_baseline_path),
                "--forbid-date-regression",
                "published_at",
            ]
        )
        == 0
    )
    assert (
        check_cli.main(
            [
                str(earlier_csv),
                "--baseline",
                str(flat_baseline_path),
                "--forbid-date-regression",
                "published_at",
            ]
        )
        == 1
    )

    # CLI default starter policy (no explicit flags) catches rollback against flat baseline.
    assert check_cli.main([str(earlier_csv), "--baseline", str(flat_baseline_path)]) == 1
    assert check_cli.main([str(later_csv), "--baseline", str(flat_baseline_path)]) == 0


def test_legacy_flat_summary_without_date_stats_loads_and_reports_not_in_baseline(
    tmp_path: Path, report_schema_validator: Any
) -> None:
    base_csv = tmp_path / "base.csv"
    base_csv.write_text("published_at,x\n2026-06-01,1\n2026-06-10,2\n", encoding="utf-8")
    earlier_csv = tmp_path / "earlier.csv"
    earlier_csv.write_text("published_at,x\n2026-06-01,1\n2026-06-05,2\n", encoding="utf-8")

    legacy_doc = dp.profile(base_csv).to_dict()
    _column(legacy_doc, "published_at").pop("stats")
    assert not list(report_schema_validator.iter_errors(legacy_doc))

    legacy_path = tmp_path / "legacy-flat.json"
    legacy_path.write_text(json.dumps(legacy_doc), encoding="utf-8")

    loaded = dp.ProfileReport.load(legacy_path)
    assert loaded["published_at"].min_datetime is None
    assert loaded["published_at"].max_datetime is None
    assert loaded["published_at"].duration_days is None
    assert "stats" not in _column(loaded.to_dict(), "published_at")
    assert "forbid_date_regression" not in loaded.starter_policy()

    result = dp.profile(earlier_csv).check(baseline=loaded, forbid_date_regression=["published_at"])
    assert result.verdict == "inconclusive"
    assert result.checks[0].reason == {"reason": "not_in_baseline"}

    # CLI exits 2 (inconclusive) for an older flat summary without date stats.
    assert (
        check_cli.main(
            [
                str(earlier_csv),
                "--baseline",
                str(legacy_path),
                "--forbid-date-regression",
                "published_at",
            ]
        )
        == 2
    )


@pytest.mark.parametrize(
    ("field", "bad_value", "schema_rejects"),
    [
        ("min_datetime", None, True),
        ("min_datetime", 20240101, True),
        ("max_datetime", None, True),
        ("max_datetime", 20241231, True),
        ("duration_days", None, True),
        ("duration_days", "31", True),
        ("duration_days", True, True),
        ("duration_days", float("nan"), False),
        ("year_distribution", None, True),
        ("year_distribution", {"bad": 1}, False),
        ("year_distribution", {"2024": -1}, True),
        ("month_distribution", None, True),
        ("month_distribution", {"-1": 1}, False),
        ("month_distribution", {"1": "two"}, True),
        # A leading zero is not JSON number form, which the canonical reader needs.
        ("month_distribution", {"01": 1}, False),
        ("hour_distribution", {"007": 1}, False),
        ("day_of_week_distribution", None, True),
        ("day_of_week_distribution", ["Monday"], True),
        ("hour_distribution", None, True),
        ("hour_distribution", {"10": True}, True),
        ("slash_date_order", None, True),
        ("slash_date_order", "year_first", True),
        ("largest_gap", None, True),
        ("largest_gap", {"days": "31", "from": "2024-01-01", "to": "2024-02-01"}, True),
        ("largest_gap", {"days": True, "from": "2024-01-01", "to": "2024-02-01"}, True),
    ],
)
def test_explicit_null_or_malformed_flat_date_stat_is_rejected(
    field: str, bad_value: Any, schema_rejects: bool, report_schema_validator: Any
) -> None:
    summary = dp.profile({"d": ["01/02/2024 08:00:00", "12/31/2024 23:00:00"]}).to_dict()
    summary["columns"][0]["stats"][field] = bad_value
    path = f"columns[0].stats.{field}"
    with pytest.raises(ValueError, match=rf"'{re.escape(path)}' must be"):
        dp.ProfileReport.from_dict(summary)
    if schema_rejects:
        assert list(report_schema_validator.iter_errors(summary))
