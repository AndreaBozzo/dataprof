"""Variance and identifier binding on every input route (#1594).

The in-memory routes (dict, CSV bytes) used to reduce values in SIMD lanes
while every streaming route folded them in source order, so the two landed on
either side of a rounding tie. The Arrow CSV reader dropped the identifier
hint when quality was off, so a CSV file reported no hint binding where the
same data as a dict or an Arrow table did.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

_SPREAD = ("min", "max", "mean", "std_dev", "variance", "coefficient_of_variation")
_SHAPE = ("skewness", "kurtosis")
# The reservoir holds 10,000 values; above that the shape statistics are
# taken from a sample, which each route draws on its own.
_SAMPLE_THRESHOLD = 10_000


def _text(value: float | None) -> str:
    return "" if value is None else repr(value)


def _routes(values: list[float | None], tmp_path: Path) -> dict[str, Callable[[], Any]]:
    """Every route the values can take, each as a function returning a report."""
    csv = ("x\n" + "".join(f"{_text(v)}\n" for v in values)).encode()
    jsonl = "".join(json.dumps({"x": v}) + "\n" for v in values).encode()
    table = pa.table({"x": pa.array(values, type=pa.float64())})
    csv_path = tmp_path / "x.csv"
    csv_path.write_bytes(csv)
    jsonl_path = tmp_path / "x.jsonl"
    jsonl_path.write_bytes(jsonl)
    parquet_path = tmp_path / "x.parquet"
    pq.write_table(table, parquet_path)
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    routes: dict[str, Callable[[], Any]] = {
        "dict": lambda: dp.profile({"x": values}),
        "csv_file": lambda: dp.profile(csv_path),
        "csv_bytes": lambda: dp.profile(csv, format="csv"),
        "jsonl_file": lambda: dp.profile(jsonl_path),
        "jsonl_bytes": lambda: dp.profile(jsonl, format="jsonl"),
        "arrow_table": lambda: dp.profile(table),
        "arrow_stream": lambda: dp.profile(
            pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
        ),
        "parquet_file": lambda: dp.profile(parquet_path),
        "parquet_bytes": lambda: dp.profile(buffer.getvalue(), format="parquet"),
    }
    routes["pandas"] = lambda: dp.profile(table.to_pandas())
    routes["polars"] = lambda: dp.profile(pl.from_arrow(table))
    return routes


def _tie(n: int) -> list[float | None]:
    return [0.52] * 15 + [0.0] * (n - 15)


def _wave(n: int) -> list[float | None]:
    return [round(((i * 37) % 101) / 100 - 0.3, 2) for i in range(n)]


_CASES: dict[str, list[float | None]] = {
    "tie_65": _tie(65),
    "tie_64": _tie(64),
    "tie_63": _tie(63),
    "tie_10001": _tie(10_001),
    "wave_63": _wave(63),
    "wave_64": _wave(64),
    "wave_65": _wave(65),
    "wave_10001": _wave(10_001),
    "negative": [-1.5, -2.25, -0.125, -7.0] * 20,
    "zeros": [0.0, 0.0, 0.0, 0.0] * 20,
    "signed_zero": [0.0, -0.0] * 40,
    "all_equal": [3.14] * 70,
    "one_value": [2.5],
    "nulls_mixed": [0.52, None, 0.0, None] * 20,
    "empty": [],
}


def _stats(report: Any, keys: tuple[str, ...]) -> dict[str, Any]:
    columns = report.to_dict()["columns"]
    stats = (columns[0].get("stats") or {}) if columns else {}
    return {key: stats.get(key) for key in keys}


@pytest.mark.parametrize("case", _CASES)
def test_variance_on_every_route(case: str, tmp_path: Path) -> None:
    values = _CASES[case]
    keys = _SPREAD if len(values) > _SAMPLE_THRESHOLD else _SPREAD + _SHAPE
    observed: dict[str, dict[str, Any]] = {}
    errors: list[str] = []
    for route, run in _routes(values, tmp_path).items():
        try:
            observed[route] = _stats(run(), keys)
        except Exception as error:  # a route that fails is a wrong (route, column)
            errors.append(f"{route}: {type(error).__name__}: {error}")
    reference = observed.get("csv_file")
    wrong = [
        f"{route}: {got} != {reference}" for route, got in observed.items() if got != reference
    ]
    assert not errors + wrong, f"{case}\n" + "\n".join(errors + wrong)


def test_tie_column_reports_the_rounded_up_variance(tmp_path: Path) -> None:
    # Fifteen 0.52 and fifty 0.0: exactly 39/800 = 0.04875, which both
    # reductions land next to, and the contract rounds the stored f64.
    wrong = []
    for route, run in _routes(_tie(65), tmp_path).items():
        variance = _stats(run(), ("variance",))["variance"]
        if variance != 0.0488:
            wrong.append(f"{route}: {variance}")
    assert not wrong, "\n".join(wrong)


def _binding_routes(tmp_path: Path) -> dict[str, Callable[..., Any]]:
    csv = b"x\n12\n345\n"
    csv_path = tmp_path / "id.csv"
    csv_path.write_bytes(csv)
    jsonl = b'{"x":12}\n{"x":345}\n'
    jsonl_path = tmp_path / "id.jsonl"
    jsonl_path.write_bytes(jsonl)
    table = pa.table({"x": [12, 345]})
    parquet_path = tmp_path / "id.parquet"
    pq.write_table(table, parquet_path)
    return {
        "dict": lambda **kw: dp.profile({"x": [12, 345]}, **kw),
        "csv_file": lambda **kw: dp.profile(csv_path, **kw),
        "csv_bytes": lambda **kw: dp.profile(csv, format="csv", **kw),
        "jsonl_file": lambda **kw: dp.profile(jsonl_path, **kw),
        "arrow_table": lambda **kw: dp.profile(table, **kw),
        "arrow_stream": lambda **kw: dp.profile(
            pa.RecordBatchReader.from_batches(table.schema, table.to_batches()), **kw
        ),
        "parquet_file": lambda **kw: dp.profile(parquet_path, **kw),
    }


@pytest.mark.parametrize("metrics", [["statistics"], ["statistics", "quality"], None])
def test_identifier_binding_on_every_route(metrics: list[str] | None, tmp_path: Path) -> None:
    options: dict[str, Any] = {"identifier_columns": ["x"]}
    if metrics is not None:
        options["metrics"] = metrics
    expected = [
        {
            "column": "x",
            "kind": "identifier",
            "checked_values": 2,
            "matched_values": 2,
            "exact": True,
        }
    ]
    wrong = []
    for route, run in _binding_routes(tmp_path).items():
        bindings = run(**options).to_dict().get("semantic_hint_bindings")
        if bindings != expected:
            wrong.append(f"{route}: {bindings}")
    assert not wrong, "\n".join(wrong)
