"""Start/end pairs compare times, on every route (#1471)."""

from __future__ import annotations

import asyncio
import datetime as dt
import importlib.util
import json
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof import _dataprof

PAIR = ("opened", "closed")
OPTIONS: dict[str, Any] = {"temporal_pairs": [PAIR], "reference_date": "2026-04-05"}
# Row 1 ends two hours early, row 2 a day early, row 3 in order.
TEXT: dict[str, list[str]] = {
    "opened": ["2026-04-04T12:00:00"] * 3,
    "closed": ["2026-04-04T10:00:00", "2026-04-03T10:00:00", "2026-04-04T14:00:00"],
}
NATIVE = {name: [dt.datetime.fromisoformat(v) for v in values] for name, values in TEXT.items()}
ZONED = {
    name: [value.replace(tzinfo=dt.UTC) for value in values] for name, values in NATIVE.items()
}
Route = Callable[[Path], Any]


def _rows() -> list[dict[str, str]]:
    return [dict(zip(TEXT, row)) for row in zip(*TEXT.values())]


def _csv() -> str:
    return "\n".join(["opened,closed", *(",".join(row.values()) for row in _rows())]) + "\n"


def _file(name: str, text: str, **options: Any) -> Route:
    def run(tmp_path: Path) -> Any:
        path = tmp_path / name
        path.write_text(text, encoding="utf-8")
        return dp.profile(str(path), **OPTIONS, **options)

    return run


def _parquet(table: Callable[[], Any], name: str) -> Route:
    def run(tmp_path: Path) -> Any:
        import pyarrow.parquet as pq

        path = tmp_path / name
        pq.write_table(table(), path)
        return dp.profile(str(path), **OPTIONS)

    return run


def _routes() -> dict[str, Route]:
    jsonl = "".join(json.dumps(row) + "\n" for row in _rows())
    routes: dict[str, Route] = {
        "csv auto": _file("a.csv", _csv()),
        "csv incremental": _file("i.csv", _csv(), engine="incremental"),
        "csv columnar": _file("c.csv", _csv(), engine="columnar"),
        "csv bytes": lambda _: dp.profile(_csv().encode(), format="csv", **OPTIONS),
        "json": _file("a.json", json.dumps(_rows())),
        "jsonl": _file("a.jsonl", jsonl),
        "jsonl bytes": lambda _: dp.profile(jsonl.encode(), format="jsonl", **OPTIONS),
        "dict text": lambda _: dp.profile(TEXT, **OPTIONS),
        "dict native": lambda _: dp.profile(NATIVE, **OPTIONS),
        "dict zoned": lambda _: dp.profile(ZONED, **OPTIONS),
        "records": lambda _: dp.profile(_rows(), **OPTIONS),
    }
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        routes["pandas native"] = lambda _: dp.profile(pd.DataFrame(NATIVE), **OPTIONS)
        routes["pandas zoned"] = lambda _: dp.profile(pd.DataFrame(ZONED), **OPTIONS)
        routes["pandas text"] = lambda _: dp.profile(pd.DataFrame(TEXT), **OPTIONS)
    if importlib.util.find_spec("polars") is not None:
        import polars as pl

        routes["polars native"] = lambda _: dp.profile(pl.DataFrame(NATIVE), **OPTIONS)
        routes["polars text"] = lambda _: dp.profile(pl.DataFrame(TEXT), **OPTIONS)
    if importlib.util.find_spec("pyarrow") is not None:
        import pyarrow as pa

        def timestamps(unit: str, tz: str | None) -> Any:
            return pa.table({n: pa.array(v, pa.timestamp(unit, tz)) for n, v in NATIVE.items()})

        for unit in ("s", "ms", "us", "ns"):
            for tz in (None, "UTC", "Europe/Rome"):

                def table(unit: str = unit, tz: str | None = tz) -> Any:
                    return timestamps(unit, tz)

                routes[f"arrow {unit} {tz}"] = lambda _, table=table: dp.profile(table(), **OPTIONS)
                name = f"{unit}-{str(tz).replace('/', '-')}.parquet"
                routes[f"parquet {unit} {tz}"] = _parquet(table, name)
        routes["parquet text"] = _parquet(lambda: pa.table(TEXT), "text.parquet")
        routes["arrow reader"] = lambda _: dp.profile(
            pa.table(NATIVE).to_reader(max_chunksize=1), **OPTIONS
        )
    return routes


def _found(report: Any) -> tuple[int, int, str]:
    timeliness = report.quality.timeliness
    return (
        timeliness["temporal_pairs_checked"],
        timeliness["temporal_violations"],
        report.metric_semantics["temporal_pair_order"],
    )


def test_async_routes(tmp_path: Path) -> None:
    path = tmp_path / "async.csv"
    path.write_text(_csv(), encoding="utf-8")

    async def reports() -> dict[str, Any]:
        found: dict[str, Any] = {
            "file": await dp.asyncio.profile_file(str(path), **OPTIONS),
            "bytes": await dp.asyncio.profile_bytes(_csv().encode(), format="csv", **OPTIONS),
        }
        if _dataprof._compiled_capabilities["sqlite"]:
            from dataprof._dataprof import analyze_database_async

            database = tmp_path / "pairs.db"
            connection = sqlite3.connect(database)
            connection.execute("CREATE TABLE t (opened TEXT, closed TEXT)")
            connection.executemany("INSERT INTO t VALUES (:opened, :closed)", _rows())
            connection.commit()
            connection.close()
            query = "SELECT opened AS start_date, closed AS end_date FROM t"
            found["sqlite"] = dp.ProfileReport(await analyze_database_async(str(database), query))
        return found

    found = {label: _found(report) for label, report in asyncio.run(reports()).items()}
    assert all(value == (3, 2, "timestamp") for value in found.values()), found


def test_an_end_before_its_start_on_the_same_day_is_counted_on_every_route(
    tmp_path: Path,
) -> None:
    wrong = {}
    for label, route in _routes().items():
        report = route(tmp_path)
        found = _found(report)
        if found != (3, 2, "timestamp"):
            wrong[label] = found
    assert not wrong


def test_the_issue_example_fails_the_gate() -> None:
    def verdict(closed: str) -> str:
        report = dp.profile({"opened": ["2026-04-04T12:00:00"], "closed": [closed]}, **OPTIONS)
        return report.check(min_dimension_scores={"timeliness": 100}).verdict

    assert verdict("2026-04-04T10:00:00") == "fail"
    assert verdict("2026-04-03T10:00:00") == "fail"
    assert verdict("2026-04-04T14:00:00") == "pass"
    assert verdict("2026-04-04") == "pass"


@pytest.mark.parametrize("kind", ["date32", "date64"])
def test_a_native_date_covers_its_day(kind: str, tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    table = pa.table(
        {
            "opened": pa.array([dt.datetime(2026, 4, 4, 12)], pa.timestamp("us")),
            "closed": pa.array([dt.date(2026, 4, 4)], getattr(pa, kind)()),
        }
    )
    path = tmp_path / "dates.parquet"
    pq.write_table(table, path)
    for source in (table, str(path)):
        assert _found(dp.profile(source, **OPTIONS))[:2] == (1, 0)


def test_an_older_baseline_is_not_comparable() -> None:
    report = dp.profile(TEXT, **OPTIONS)
    document = json.loads(report.to_json())
    assert document["metric_semantics"].pop("temporal_pair_order") == "timestamp"
    document["quality"]["scores"]["dimension_scores"]["timeliness"] = 100.0
    document["quality"]["scores"]["overall_score"] = 100.0
    legacy = dp.ProfileReport.from_json(json.dumps(document))
    result = report.check(
        baseline=legacy,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"timeliness": 0.0, "completeness": 0.0},
    )
    found = {check.dimension: (check.status, check.reason) for check in result.checks}
    reason = {"reason": "definition_not_comparable", "definition": "temporal_pair_order"}
    assert found[None] == ("not_evaluated", reason)
    assert found["timeliness"] == ("not_evaluated", reason)
    assert found["completeness"][0] == "passed"
