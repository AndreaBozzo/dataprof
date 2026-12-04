"""Datetimes without seconds, other date forms with a time, short offsets (#815).

`tests/it/minute_datetimes.rs` is the Rust twin, over the file routes. Here
the routes are the in-memory ones and CSV bytes, and the case the issue
replayed: a feed's received-at column of ``dd/mm/yyyy hh:mm`` values, declared
temporal, where ``max_date_age`` was not evaluated and the hint was refused.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import dataprof as dp
import pytest

pd = pytest.importorskip("pandas")

REF = "2026-06-01"

#: (column, two cells on the UTC dates 2026-05-31 and 2026-06-01)
CASES: list[tuple[str, list[str]]] = [
    ("iso_t", ["2026-05-31T12:00", "2026-06-01T12:00"]),
    ("iso_space", ["2026-05-31 12:00", "2026-06-01 12:00"]),
    ("day_first", ["31/05/2026 12:00", "01/06/2026 12:00"]),
    ("month_first", ["05/31/2026 12:00", "06/01/2026 12:00"]),
    ("dashed", ["31-05-2026 12:00", "01-06-2026 12:00:00"]),
    ("dotted", ["31.05.2026 12:00", "01.06.2026 12:00"]),
    ("year_slash", ["2026/05/31 12:00", "2026/06/01 12:00:30"]),
    ("hour_offset", ["2026-06-01 01:00:00+02", "2026-06-01 12:00:00+00"]),
    ("basic_offset", ["2026-05-31T12:00+0000", "2026-05-31T20:00-0500"]),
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


def test_minute_datetimes_are_dates_on_every_python_route():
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
            # Age 0 puts the newest UTC date on the reference date, 2026-06-01;
            # a gap of 1 between two values puts the oldest on 2026-05-31.
            result = report.check(**checks)
            got = [(check.status, check.observed) for check in result.checks]
            if got != [("passed", 0), ("passed", 1)]:
                wrong.append(f"{name} [{route}]: {got}")
    assert not wrong, "\n".join(wrong)


def test_a_stalled_feed_fails_on_its_received_at_column():
    # The replayed incident's shape: every value `dd/mm/yyyy hh:mm`, the last
    # one eleven months before the reference date. The column is declared
    # temporal, which used to raise "0 of 4 value(s) matched".
    cells = ["03/06/2025 09:15", "04/06/2025 09:20", "05/06/2025 09:10", "06/06/2025 09:30"]
    report = dp.profile(_csv("received_at", cells), format="csv", reference_date="2026-05-06")
    hinted = dp.profile(
        _csv("received_at", cells),
        format="csv",
        reference_date="2026-05-06",
        temporal_columns=["received_at"],
    )
    for label, profiled in (("inferred", report), ("declared", hinted)):
        result = profiled.check(max_date_age={"received_at": 14})
        check = result.checks[0]
        assert (check.status, check.observed) == ("failed", 334), label
    timeliness = hinted.to_dict()["quality"]["timeliness"]
    assert timeliness["invalid_date_values"] == 0
