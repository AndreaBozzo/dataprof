"""Dates with a one-digit day, month or hour (#815).

`tests/it/single_digit_dates.rs` is the Rust twin, over the file routes. Here
the routes are the in-memory ones and CSV bytes, and the spreadsheet export a
US team writes: ``m/d/yyyy h:mm``, declared temporal.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import dataprof as dp
import pytest

pd = pytest.importorskip("pandas")

REF = "2026-06-01"

#: (column, two cells on the dates 2026-05-31 and 2026-06-01)
CASES: list[tuple[str, list[str]]] = [
    ("day_first", ["31/5/2026", "1/6/2026"]),
    ("month_first", ["5/31/2026", "6/1/2026"]),
    ("dashed", ["31-5-2026", "1-6-2026"]),
    ("dotted", ["31.5.2026", "1.6.2026"]),
    ("iso", ["2026-5-31", "2026-6-1"]),
    ("year_slash", ["2026/5/31", "2026/6/1"]),
    ("slash_time", ["5/31/2026 8:30", "6/1/2026 18:05"]),
    ("dotted_time", ["31.5.2026 7:00", "1.6.2026 9:15:30"]),
]


def _csv(column: str, cells: list[str]) -> bytes:
    return (column + "\n" + "\n".join(cells) + "\n").encode()


ROUTES: dict[str, Callable[[str, list[str]], dp.ProfileReport]] = {
    "dict": lambda name, cells: dp.profile({name: cells}, reference_date=REF),
    "list of records": lambda name, cells: dp.profile(
        [{name: cell} for cell in cells], reference_date=REF
    ),
    "pandas object": lambda name, cells: dp.profile(
        pd.DataFrame({name: pd.Series([*cells, "NA"], dtype=object)}), reference_date=REF
    ),
    "csv bytes": lambda name, cells: dp.profile(
        _csv(name, cells), format="csv", reference_date=REF
    ),
    "csv bytes columnar": lambda name, cells: dp.profile(
        _csv(name, cells), format="csv", engine="columnar", reference_date=REF
    ),
}


def test_single_digit_dates_are_dates_on_every_python_route():
    wrong = []
    for name, cells in CASES:
        checks: dict[str, Any] = {"max_date_age": {name: 0}, "max_date_gap": {name: 1}}
        for route, profile in ROUTES.items():
            report = profile(name, cells)
            column = report.to_dict()["columns"][0]
            if column["data_type"] != "date":
                wrong.append(f"{name} [{route}]: typed {column['data_type']}")
                continue
            if column["invalid_count"] != 0:
                wrong.append(f"{name} [{route}]: {column['invalid_count']} invalid")
            # Age 0 puts the newest date on the reference date, 2026-06-01;
            # a gap of 1 between two values puts the oldest on 2026-05-31.
            result = report.check(**checks)
            got = [(check.status, check.observed) for check in result.checks]
            if got != [("passed", 0), ("passed", 1)]:
                wrong.append(f"{name} [{route}]: {got}")
    assert not wrong, "\n".join(wrong)


def test_a_us_export_column_takes_a_temporal_hint():
    # Typed as text, the column refused the hint with "0 of 4 value(s)
    # matched"; as dates it is measured against the reference date.
    cells = ["6/3/2025 9:15", "6/4/2025 9:20", "6/5/2025 9:10", "6/6/2025 9:30"]
    report = dp.profile(
        _csv("received_at", cells),
        format="csv",
        reference_date="2026-05-06",
        temporal_columns=["received_at"],
    )
    check = report.check(max_date_age={"received_at": 14}).checks[0]
    assert (check.status, check.observed) == ("failed", 334)
    assert report.to_dict()["quality"]["timeliness"]["invalid_date_values"] == 0
