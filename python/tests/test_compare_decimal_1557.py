"""Regression guards for #1557: exact decimal delta past i128 alignment."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import dataprof as dp
import pytest


def _flat(report: dp.ProfileReport) -> dp.ProfileReport:
    return dp.ProfileReport.from_dict(report.to_dict())


def _forms(a: dp.ProfileReport, b: dp.ProfileReport) -> list[tuple[str, dict[str, Any]]]:
    return [
        ("report/report", a.compare(b)),
        ("summary/summary", _flat(a).compare(_flat(b))),
        ("report/summary", a.compare(_flat(b))),
        ("summary/report", _flat(a).compare(b)),
    ]


def _arrow_report(vals: list[str], decimal_type: Any) -> dp.ProfileReport:
    pa = pytest.importorskip("pyarrow")
    return dp.profile(pa.table({"x": pa.array([Decimal(v) for v in vals], decimal_type)}))


def test_decimal256_max_delta_past_i128_alignment_live_and_summary():
    pa = pytest.importorskip("pyarrow")
    dec_type = pa.decimal256(76, 4)
    a_exact = "17014118346046923173168730371588411"
    b_exact = "17014118346046923173168730371588410.5727"
    a = _arrow_report([a_exact, "1"], dec_type)
    b = _arrow_report([b_exact, "1"], dec_type)

    for form, delta in _forms(a, b):
        entry = delta["columns"]["x"]["statistics"]["max"]
        assert entry["delta"] == -0.4273, form
        assert entry["exact"] == {"a": a_exact, "b": b_exact}, form

    for form, delta in _forms(b, a):
        entry = delta["columns"]["x"]["statistics"]["max"]
        assert entry["delta"] == 0.4273, form
        assert entry["exact"] == {"a": b_exact, "b": a_exact}, form


def test_decimal128_min_rel_pct_uses_exact_baseline_live_and_summary():
    pa = pytest.importorskip("pyarrow")
    dec_type = pa.decimal128(10, 5)
    a = _arrow_report(["0.00006", "1"], dec_type)
    b = _arrow_report(["0.00012", "1"], dec_type)

    for form, delta in _forms(a, b):
        entry = delta["columns"]["x"]["statistics"]["min"]
        assert entry["a"] == 0.0001, form
        assert entry["b"] == 0.0001, form
        assert entry["delta"] == 0.0001, form
        assert entry["rel_pct"] == 100.0, form
        assert entry["exact"] == {"a": "0.00006", "b": "0.00012"}, form

    # Even when the 4-decimal displayed baseline rounds to 0.0, the exact baseline is non-zero.
    sub_a = _arrow_report(["0.00001", "1"], dec_type)
    sub_b = _arrow_report(["0.00002", "1"], dec_type)
    for form, delta in _forms(sub_a, sub_b):
        entry = delta["columns"]["x"]["statistics"]["min"]
        assert entry["a"] == 0.0, form
        assert entry["rel_pct"] == 100.0, form

    # True zero baseline keeps rel_pct absent.
    zero_a = _arrow_report(["0.00000", "1"], dec_type)
    for form, delta in _forms(zero_a, sub_b):
        assert delta["columns"]["x"]["statistics"]["min"]["rel_pct"] is None, form


def test_float_and_integer_extrema_keep_values():
    fa = dp.profile(
        {"f": [1.25, 2.75], "i": [10, 100], "big": [9007199254740992, 9007199254740992]}
    )
    fb = dp.profile({"f": [2.5, 5.5], "i": [15, 250], "big": [9007199254740993, 9007199254740993]})

    for form, delta in _forms(fa, fb):
        f_stats = delta["columns"]["f"]["statistics"]
        assert f_stats["min"]["delta"] == 1.25, form
        assert f_stats["min"]["rel_pct"] == 100.0, form
        assert "exact" not in f_stats["min"], form
        assert f_stats["max"]["delta"] == 2.75, form
        assert f_stats["max"]["rel_pct"] == 100.0, form
        assert "exact" not in f_stats["max"], form

        i_stats = delta["columns"]["i"]["statistics"]
        assert i_stats["min"]["delta"] == 5.0, form
        assert i_stats["min"]["rel_pct"] == 50.0, form
        assert i_stats["max"]["delta"] == 150.0, form
        assert i_stats["max"]["rel_pct"] == 150.0, form

        big_stats = delta["columns"]["big"]["statistics"]
        assert big_stats["min"]["delta"] == 1.0, form
        assert big_stats["min"]["rel_pct"] == 0.0, form
