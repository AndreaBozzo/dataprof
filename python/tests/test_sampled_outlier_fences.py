"""A sampled accuracy score's bounds cover a full scan's outlier fences (#1304).

`tests/it/sampled_outlier_fences.rs` is the Rust twin. Here every route that
keeps a sample (file engines, bytes, pandas, Arrow) is held to the verdict of
the same values in a dict, which keeps every value, and so is a report read
back from ``to_json()``.

A column of zeros and fives with a share of zeros near 75% has its third
quartile at 0 or 5 depending on a handful of values, so a sample can land on
either side of the full scan.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

ROWS = 40_000
# Each lays the values out in another order: primes, coprime with ROWS.
ORDERS = (7_919, 104_729, 1_299_709)
# (zeros, hundreds, value added to each), the rest fives: near the boundary
# on both sides, half zeros far from it, and 60/25/15 with every hundred an
# outlier (accuracy 85); the same past 2**53, where fences compare exactly.
CASES = [
    (zeros, hundreds, base)
    for base in (0, 2**60)
    for zeros, hundreds in ((29_992, 0), (30_008, 0), (20_000, 0), (24_000, 6_000))
]


def _values(zeros: int, base: int, order: int, hundreds: int = 0) -> list[int]:
    def value(rank: int) -> int:
        return 0 if rank < zeros else 5 if rank < ROWS - hundreds else 100

    return [base + value((row * order) % ROWS) for row in range(ROWS)]


def _csv(values: list[int]) -> str:
    return "v\n" + "\n".join(map(str, values)) + "\n"


def _routes(tmp_path: Path) -> dict[str, Callable[[list[int]], dp.ProfileReport]]:
    def file(engine: str, **kwargs: Any) -> Callable[[list[int]], dp.ProfileReport]:
        def run(values: list[int]) -> dp.ProfileReport:
            path = tmp_path / f"{engine}.csv"
            path.write_text(_csv(values))
            return dp.profile(str(path), engine=engine, **kwargs)

        return run

    return {
        "csv auto": file("auto"),
        "csv incremental": file("incremental"),
        "csv columnar": file("columnar"),
        "csv auto quality only": file("auto", metrics=["quality"]),
        "csv bytes": lambda values: dp.profile(_csv(values).encode(), format="csv"),
        "pandas": lambda values: dp.profile(pd.DataFrame({"v": values})),
        "arrow": lambda values: dp.profile(pa.table({"v": values})),
    }


def _verdict(report: dp.ProfileReport) -> str:
    return report.check(min_dimension_scores={"accuracy": 90}).verdict


def test_every_sampled_route_gives_the_verdict_of_the_dict_or_none(tmp_path: Path) -> None:
    # Outliers are unscored diagnostics (`scored: false`), so every route agrees
    # with dict that rule-free accuracy is unassessed (`inconclusive`).
    wrong = []
    for zeros, hundreds, base in CASES:
        for order in ORDERS:
            values = _values(zeros, base, order, hundreds)
            expected = _verdict(dp.profile({"v": values}))
            assert expected == "inconclusive", (zeros, base)
            for route, run in _routes(tmp_path).items():
                report = run(values)
                saved = dp.ProfileReport.from_json(report.to_json())
                for form, got in (("run", _verdict(report)), ("saved", _verdict(saved))):
                    if got != expected:
                        case = f"{zeros} zeros, {hundreds} hundreds, base {base}, order {order}"
                        wrong.append(f"{case} [{route}, {form}]: {got}, dict {expected}")
    assert not wrong, "\n".join(wrong)


def test_a_column_whose_quartiles_coincide_is_not_tested_for_outliers() -> None:
    # Coinciding quartiles skip the outlier test completely.
    quality = json.loads(dp.profile({"v": _values(30_008, 0, ORDERS[0])}).to_json())["quality"]
    assert "accuracy" not in quality["metrics"]
    assert quality["scores"]["dimension_scores"]["accuracy"] is None
    # One zero fewer than 75% runs the diagnostic outlier test (`scored: false`),
    # reporting `outlier_values_checked == ROWS` while keeping score `None`.
    quality = json.loads(dp.profile({"v": _values(29_999, 0, ORDERS[0])}).to_json())["quality"]
    assert quality["metrics"]["accuracy"]["outlier_values_checked"] == ROWS
    assert quality["scores"]["dimension_scores"]["accuracy"] is None
    semantics = dp.profile({"v": [1, 2]}).metric_semantics
    assert semantics is not None
    assert semantics["outlier_spread"] == "nonzero_iqr"


def test_an_overall_score_the_full_scan_may_lift_is_never_decided_against_it(
    tmp_path: Path,
) -> None:
    # With outliers unscored, 10,000 nulls beside 40,000 numbers scores
    # completeness 80.0 identically on dict and every streaming route.
    dims = ["completeness", "accuracy"]
    wrong = []
    values: list[int | None] = [*_values(29_992, 0, ORDERS[0]), *([None] * 10_000)]
    expected_fail = dp.profile({"v": values}, quality_dimensions=dims).check(min_quality_score=85)
    expected_pass = dp.profile({"v": values}, quality_dimensions=dims).check(min_quality_score=75)
    assert expected_fail.verdict == "fail"
    assert expected_pass.verdict == "pass"
    path = tmp_path / "v.csv"
    path.write_text("v\n" + "\n".join("null" if v is None else str(v) for v in values) + "\n")
    for engine in ("auto", "incremental", "columnar"):
        report = dp.profile(str(path), engine=engine, quality_dimensions=dims)
        scores = json.loads(report.to_json())["quality"]["scores"]["dimension_scores"]
        assert scores.get("accuracy") is None
        for form, got in (
            ("run", report),
            ("saved", dp.ProfileReport.from_json(report.to_json())),
        ):
            if got.check(min_quality_score=85).verdict != "fail":
                wrong.append(f"[{engine}, {form}] expected fail at 85")
            if got.check(min_quality_score=75).verdict != "pass":
                wrong.append(f"[{engine}, {form}] expected pass at 75")
    assert not wrong, "\n".join(wrong)
