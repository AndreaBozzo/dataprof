"""Key groups read an ambiguous slash date in its column's order (#1470)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

GROUP = ["d", "k"]
KEYS = ["Z", "A", "A"]
# The third value of `d`, and the verdict in the column's month-first order.
CASES = [("2024-01-02", "fail"), ("2024-02-01", "pass")]
Data = dict[str, list[str]]


def _data(third: str) -> Data:
    return {"d": ["12/31/2024", "01/02/2024", third], "k": KEYS}


def _rows(data: Data) -> list[dict[str, str]]:
    return [dict(zip(data, row, strict=True)) for row in zip(*data.values(), strict=True)]


def _csv(data: Data) -> str:
    return "\n".join(["d,k", *(",".join(row.values()) for row in _rows(data))]) + "\n"


def _profile(source: Any, **options: Any) -> dp.ProfileReport:
    return dp.profile(source, unique_keys=[GROUP], **options)


def _routes(tmp_path: Path) -> dict[str, Callable[[Data], dp.ProfileReport]]:
    def file(name: str, text: Callable[[Data], str], **options: Any) -> Any:
        def run(data: Data) -> dp.ProfileReport:
            path = tmp_path / name
            path.write_text(text(data), encoding="utf-8")
            return _profile(str(path), **options)

        return run

    def jsonl(data: Data) -> str:
        return "".join(json.dumps(row) + "\n" for row in _rows(data))

    def async_file(data: Data) -> dp.ProfileReport:
        path = tmp_path / "async.csv"
        path.write_text(_csv(data), encoding="utf-8")
        return asyncio.run(dp.asyncio.profile_file(str(path), unique_keys=[GROUP]))

    def async_bytes(data: Data) -> dp.ProfileReport:
        body = _csv(data).encode()
        return asyncio.run(dp.asyncio.profile_bytes(body, format="csv", unique_keys=[GROUP]))

    routes: dict[str, Callable[[Data], dp.ProfileReport]] = {
        "dict": _profile,
        "records": lambda data: _profile(_rows(data)),
        "csv auto": file("a.csv", _csv),
        "csv incremental": file("i.csv", _csv, engine="incremental"),
        "csv columnar": file("c.csv", _csv, engine="columnar"),
        "csv bytes": lambda data: _profile(_csv(data).encode(), format="csv"),
        "json": file("a.json", lambda data: json.dumps(_rows(data))),
        "jsonl": file("a.jsonl", jsonl),
        "async file": async_file,
        "async bytes": async_bytes,
    }
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        routes["pandas"] = lambda data: _profile(pd.DataFrame(data))
    if importlib.util.find_spec("polars") is not None:
        import polars as pl

        routes["polars"] = lambda data: _profile(pl.DataFrame(data))
    if importlib.util.find_spec("pyarrow") is not None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        def parquet(data: Data) -> dp.ProfileReport:
            path = tmp_path / "a.parquet"
            pq.write_table(pa.table(data), path, row_group_size=1)
            return _profile(str(path))

        for kind in ("string", "large_string", "string_view"):
            kind_type = getattr(pa, kind)()
            routes[f"arrow {kind}"] = lambda data, t=kind_type: _profile(
                pa.table({name: pa.array(values, t) for name, values in data.items()})
            )
        routes["arrow dictionary"] = lambda data: _profile(
            pa.table({n: pa.array(v).dictionary_encode() for n, v in data.items()})
        )
        routes["arrow reader"] = lambda data: _profile(pa.table(data).to_reader(max_chunksize=1))
        routes["parquet"] = parquet
    return routes


@pytest.mark.parametrize(("third", "verdict"), CASES)
@pytest.mark.parametrize("order", [[0, 1, 2], [2, 1, 0], [1, 2, 0]])
def test_the_columns_order_decides_on_every_route(
    tmp_path: Path, third: str, verdict: str, order: list[int]
) -> None:
    data = {name: [values[i] for i in order] for name, values in _data(third).items()}
    wrong = {}
    for label, route in _routes(tmp_path).items():
        report = route(data)
        for form, read in (
            ("live", report),
            ("json", dp.ProfileReport.from_json(report.to_json())),
        ):
            found = read.check(unique_columns=[tuple(GROUP)]).verdict
            if found != verdict:
                wrong[label, form] = (found, read.composite_keys)
    assert not wrong


def test_opposite_orders_are_not_evaluated() -> None:
    data = {
        "d": ["12/31/2024", "01/02/2024", "2024-02-01"],
        "k": ["31/12/2024", "03/04/2024", "2024-04-03"],
    }
    report = _profile(data)
    summary = dp.ProfileReport.from_dict(json.loads(json.dumps(report.to_dict())))
    for read in (report, dp.ProfileReport.from_json(report.to_json()), summary):
        keys = read.composite_keys
        assert keys is not None
        assert keys[0]["slash_order_conflict"] is True
    for read in (report, dp.ProfileReport.from_json(report.to_json())):
        result = read.check(unique_columns=[tuple(GROUP)])
        assert result.verdict == "inconclusive"
        assert result.checks[0].reason == {"reason": "slash_order_conflict"}
        assert result.checks[0].key == {"columns": GROUP}


def test_a_group_without_a_conflict_omits_the_field() -> None:
    keys = _profile(_data("2024-01-02")).composite_keys
    assert keys is not None
    assert "slash_order_conflict" not in keys[0]
    assert keys[0]["sample_repeated_keys"] == [["2024-01-02", "A"]]
