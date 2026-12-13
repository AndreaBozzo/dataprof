"""``ProfileReport.compare()`` reports each column's statistics (#1153).

``tests/it/compare_column_statistics.rs`` is the Rust twin. Here we also cover
the Python in-memory routes (dict, pandas, polars, PyArrow) and the
``from_dict()`` summary path.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from _provenance import as_sampled


def _flat(report: dp.ProfileReport) -> dp.ProfileReport:
    return dp.ProfileReport.from_dict(report.to_dict())


def _forms(a: dp.ProfileReport, b: dp.ProfileReport) -> list[tuple[str, dict[str, Any]]]:
    return [
        ("report/report", a.compare(b)),
        ("summary/summary", _flat(a).compare(_flat(b))),
        ("report/summary", a.compare(_flat(b))),
        ("summary/report", _flat(a).compare(b)),
    ]


def _x100_columns(scale: float) -> dict[str, list[Any]]:
    return {
        "segment": ["A"] * 50 + ["B"] * 50,
        "amount": [10.0 * scale] * 50 + [100.0 * scale] * 50,
    }


def _x100_routes(tmp_path: Path) -> list[tuple[str, dp.ProfileReport, dp.ProfileReport]]:
    cols_a = _x100_columns(1.0)
    cols_b = _x100_columns(100.0)

    csv_a_text = "segment,amount\n" + "".join(
        f"{seg},{amt:.1f}\n" for seg, amt in zip(cols_a["segment"], cols_a["amount"], strict=True)
    )
    csv_b_text = "segment,amount\n" + "".join(
        f"{seg},{amt:.1f}\n" for seg, amt in zip(cols_b["segment"], cols_b["amount"], strict=True)
    )
    csv_a = tmp_path / "a.csv"
    csv_b = tmp_path / "b.csv"
    csv_a.write_text(csv_a_text, encoding="utf-8")
    csv_b.write_text(csv_b_text, encoding="utf-8")

    jsonl_a = tmp_path / "a.jsonl"
    jsonl_b = tmp_path / "b.jsonl"
    jsonl_a.write_text(
        "".join(
            json.dumps({"segment": seg, "amount": amt}) + "\n"
            for seg, amt in zip(cols_a["segment"], cols_a["amount"], strict=True)
        ),
        encoding="utf-8",
    )
    jsonl_b.write_text(
        "".join(
            json.dumps({"segment": seg, "amount": amt}) + "\n"
            for seg, amt in zip(cols_b["segment"], cols_b["amount"], strict=True)
        ),
        encoding="utf-8",
    )

    routes: list[tuple[str, dp.ProfileReport, dp.ProfileReport]] = [
        ("dict", dp.profile(cols_a), dp.profile(cols_b)),
        ("csv file", dp.profile(str(csv_a)), dp.profile(str(csv_b))),
        (
            "csv bytes",
            dp.profile(csv_a_text.encode("utf-8"), format="csv"),
            dp.profile(csv_b_text.encode("utf-8"), format="csv"),
        ),
        ("jsonl", dp.profile(str(jsonl_a)), dp.profile(str(jsonl_b))),
    ]

    try:
        import pandas as pd

        routes.append(
            ("pandas", dp.profile(pd.DataFrame(cols_a)), dp.profile(pd.DataFrame(cols_b)))
        )
    except ImportError:
        pass

    try:
        import polars as pl

        routes.append(
            ("polars", dp.profile(pl.DataFrame(cols_a)), dp.profile(pl.DataFrame(cols_b)))
        )
    except ImportError:
        pass

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq

        table_a = pa.table(cols_a)
        table_b = pa.table(cols_b)
        routes.append(("pyarrow", dp.profile(table_a), dp.profile(table_b)))

        pq_a = tmp_path / "a.parquet"
        pq_b = tmp_path / "b.parquet"
        pq.write_table(table_a, pq_a)
        pq.write_table(table_b, pq_b)
        routes.append(("parquet", dp.profile(str(pq_a)), dp.profile(str(pq_b))))
    except ImportError:
        pass

    return routes


def test_unit_change_x100_identical_across_all_routes_and_summary_forms(tmp_path: Path):
    routes = _x100_routes(tmp_path)
    route_names = [name for name, _, _ in routes]
    assert {"dict", "csv file", "csv bytes", "jsonl"}.issubset(route_names)

    baseline = routes[0][1].compare(routes[0][2])
    expected_segment = baseline["columns"]["segment"]["statistics"]
    expected_amount = baseline["columns"]["amount"]["statistics"]

    assert list(expected_segment) == ["null_count", "unique_count"]
    assert list(expected_amount) == [
        "null_count",
        "unique_count",
        "min",
        "max",
        "mean",
        "std_dev",
    ]
    assert expected_amount["min"]["a"] == 10.0
    assert expected_amount["min"]["b"] == 1000.0
    assert expected_amount["min"]["delta"] == 990.0
    assert expected_amount["min"]["rel_pct"] == 9900.0
    assert expected_amount["max"]["delta"] == 9900.0
    assert expected_amount["mean"]["delta"] == 5445.0
    assert expected_amount["std_dev"]["rel_pct"] == 9900.0
    assert expected_amount["null_count"]["delta"] == 0
    assert type(expected_amount["null_count"]["delta"]) is int
    assert expected_amount["unique_count"]["delta"] == 0
    assert type(expected_amount["unique_count"]["delta"]) is int
    assert expected_amount["unique_count"]["approximate"] == {"a": False, "b": False}

    wrong: list[str] = []
    for route, a, b in routes:
        for form, delta in _forms(a, b):
            for column, expected in (("segment", expected_segment), ("amount", expected_amount)):
                got = delta["columns"][column]["statistics"]
                if list(got) != list(expected):
                    wrong.append(
                        f"{route}/{form}/{column}: key order {list(got)} != {list(expected)}"
                    )
                for stat, exp_val in expected.items():
                    if got.get(stat) != exp_val:
                        wrong.append(
                            f"{route}/{form}/{column}/{stat}: "
                            f"got {got.get(stat)!r}, expected {exp_val!r}"
                        )
    assert not wrong, "\n".join(wrong)


def test_absent_column_all_null_and_type_change():
    a = dp.profile({"only_a": [10, 20], "all_null": [None, None], "changed": [10, 20]})
    b = dp.profile({"only_b": [5, 15], "all_null": [10, 20], "changed": ["alpha", "beta"]})

    for form, delta in _forms(a, b):
        only_a = delta["columns"]["only_a"]["statistics"]
        assert only_a["min"]["a"] == 10.0, form
        assert only_a["min"]["b"] is None, form
        assert only_a["min"]["delta"] is None, form
        assert only_a["min"]["rel_pct"] is None, form

        only_b = delta["columns"]["only_b"]["statistics"]
        assert only_b["min"]["a"] is None, form
        assert only_b["min"]["b"] == 5.0, form
        assert only_b["min"]["delta"] is None, form

        all_null = delta["columns"]["all_null"]["statistics"]
        assert all_null["null_count"]["a"] == 2, form
        assert all_null["null_count"]["b"] == 0, form
        assert all_null["null_count"]["delta"] == -2, form
        for stat in ("min", "max", "mean", "std_dev"):
            assert all_null[stat]["a"] is None, f"{form}/{stat}"
            assert all_null[stat]["b"] is not None, f"{form}/{stat}"
            assert all_null[stat]["delta"] is None, f"{form}/{stat}"

        changed = delta["columns"]["changed"]["statistics"]
        assert changed["null_count"]["delta"] == 0, form
        assert changed["unique_count"]["delta"] == 0, form
        for stat in ("min", "max", "mean", "std_dev"):
            assert changed[stat]["a"] is not None, f"{form}/{stat}"
            assert changed[stat]["b"] is None, f"{form}/{stat}"
            assert changed[stat]["delta"] is None, f"{form}/{stat}"
        assert changed["min"]["exact"] == {"a": "10", "b": None}, form


def test_negative_and_zero_baseline_rel_pct():
    a = dp.profile({"neg": [-10.0, -10.0], "zero": [0.0, 0.0]})
    b = dp.profile({"neg": [-5.0, -5.0], "zero": [25.0, 25.0]})
    for form, delta in _forms(a, b):
        neg = delta["columns"]["neg"]["statistics"]
        assert neg["min"]["delta"] == 5.0, form
        assert neg["min"]["rel_pct"] == 50.0, form
        zero = delta["columns"]["zero"]["statistics"]
        assert zero["min"]["delta"] == 25.0, form
        assert zero["min"]["rel_pct"] is None, form


def test_integers_past_2_to_53_and_float_exact_omission():
    a = dp.profile({"ts": [9007199254740992, 9007199254740992], "f": [1.25, 2.75]})
    b = dp.profile({"ts": [9007199254740993, 9007199254740993], "f": [2.5, 5.5]})
    for form, delta in _forms(a, b):
        for stat in ("min", "max"):
            ts_entry = delta["columns"]["ts"]["statistics"][stat]
            assert ts_entry["delta"] == 1.0, f"{form}/{stat}"
            assert ts_entry["exact"] == {
                "a": "9007199254740992",
                "b": "9007199254740993",
            }, f"{form}/{stat}"
            f_entry = delta["columns"]["f"]["statistics"][stat]
            assert "exact" not in f_entry, f"{form}/{stat}"


def test_decimal_typed_arrow_column_exact_delta():
    pa = pytest.importorskip("pyarrow")
    dec_type = pa.decimal128(22, 4)
    a = dp.profile(
        pa.table({"price": pa.array([Decimal("10000000000000000.0001")] * 2, type=dec_type)})
    )
    b = dp.profile(
        pa.table({"price": pa.array([Decimal("10000000000000000.0002")] * 2, type=dec_type)})
    )
    for form, delta in _forms(a, b):
        for stat in ("min", "max"):
            entry = delta["columns"]["price"]["statistics"][stat]
            assert entry["delta"] == 0.0001, f"{form}/{stat}"
            assert entry["exact"] == {
                "a": "10000000000000000.0001",
                "b": "10000000000000000.0002",
            }, f"{form}/{stat}"


def test_unique_count_exact_vs_approximate():
    data = {"k": list(range(100))}
    exact = dp.profile(data, unique_count_exact_limits={"k": 200})
    approx = dp.profile(data, unique_count_exact_limits={"k": 10})
    for form, delta in _forms(exact, approx):
        uc = delta["columns"]["k"]["statistics"]["unique_count"]
        assert uc["a"] == 100, form
        assert isinstance(uc["b"], int), form
        assert isinstance(uc["delta"], int), form
        assert uc["approximate"] == {"a": False, "b": True}, form


def test_one_new_null_in_30000_rows():
    vals_a: list[int | None] = list(range(30_000))
    vals_b: list[int | None] = [None] + list(range(1, 30_000))
    a = dp.profile({"v": vals_a})
    b = dp.profile({"v": vals_b})
    for form, delta in _forms(a, b):
        col = delta["columns"]["v"]
        assert col["null_pct_delta"] == 0.0, form
        nc = col["statistics"]["null_count"]
        assert nc["a"] == 0, form
        assert nc["b"] == 1, form
        assert nc["delta"] == 1, form
        assert nc["rel_pct"] is None, form


def test_evidence_truncated_sampled_and_over_10k_complete(tmp_path: Path):
    csv = tmp_path / "rows.csv"
    csv.write_text("v\n" + "".join(f"{i}\n" for i in range(200)), encoding="utf-8")
    exact = dp.profile(str(csv))
    truncated = dp.profile(str(csv), stop_condition=dp.StopCondition.max_rows(50))
    sampled = as_sampled(dp.profile(str(csv)))

    for partial, reason in ((truncated, "truncated"), (sampled, "sampled")):
        delta = exact.compare(partial)
        for stat, entry in delta["columns"]["v"]["statistics"].items():
            assert entry["evidence"]["a"] == {"coverage": "complete"}, stat
            assert entry["evidence"]["b"] == {"coverage": "incomplete", "reason": reason}, stat

    big = dp.profile({"v": list(range(10_500))})
    assert big["v"].is_approximate is True
    delta = big.compare(big)
    for stat, entry in delta["columns"]["v"]["statistics"].items():
        assert entry["evidence"] == {
            "a": {"coverage": "complete"},
            "b": {"coverage": "complete"},
        }, stat


def test_live_vs_reloaded_json_near_4e11():
    live = dp.profile({"x": [1.5, 400000000000.0003662109375]})
    reloaded = dp.ProfileReport.from_json(live.to_json())
    flat = _flat(live)
    for label, other in (("reloaded", reloaded), ("flat", flat)):
        delta = live.compare(other)
        mx = delta["columns"]["x"]["statistics"]["max"]
        assert mx["a"] == mx["b"], label
        assert mx["delta"] == 0.0, label
        assert mx["rel_pct"] == 0.0, label


def test_configuration_duplicate_rows_exact_limit():
    data = {"a": [1, 2], "b": [3, 4]}
    default_a = dp.profile(data)
    default_b = dp.profile(data)
    custom = dp.profile(data, duplicate_rows_exact_limit=250)
    no_quality = dp.profile(data, metrics=["schema", "statistics"])

    for form, delta in _forms(default_a, default_b):
        cfg = delta["configuration"]["duplicate_rows_exact_limit"]
        assert cfg == {"a": 1_000_000, "b": 1_000_000, "same": True}, form

    for form, delta in _forms(default_a, custom):
        cfg = delta["configuration"]["duplicate_rows_exact_limit"]
        assert cfg == {"a": 1_000_000, "b": 250, "same": False}, form

    for form, delta in _forms(default_a, no_quality):
        cfg = delta["configuration"]["duplicate_rows_exact_limit"]
        assert cfg == {"a": 1_000_000, "b": None, "same": None}, form
