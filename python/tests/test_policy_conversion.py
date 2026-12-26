"""Python objects handed to the Rust policy reader (#1404).

``tests/fixtures/quality_gate_parity.json`` covers what a JSON file can hold.
These are the objects only ``check()`` can receive.
"""

from __future__ import annotations

import enum
from collections import UserDict, UserList
from decimal import Decimal
from fractions import Fraction
from typing import Any

import dataprof as dp
import pytest

np = pytest.importorskip("numpy")


class Limit(enum.IntEnum):
    ONE = 1


@pytest.fixture(scope="module")
def report() -> dp.ProfileReport:
    return dp.profile({"id": [1, 2], "x": [0.5, None]})


@pytest.mark.parametrize(
    ("policy", "plain"),
    [
        ({"min_rows": Limit.ONE}, {"min_rows": 1}),
        ({"max_null_count": UserDict({"x": 1})}, {"max_null_count": {"x": 1}}),
        ({"require_columns": UserList(["id"])}, {"require_columns": ["id"]}),
        ({"require_columns": ("id", "id")}, {"require_columns": ["id"]}),
        ({"exact_columns": UserList(["id", "x"])}, {"exact_columns": ["id", "x"]}),
        ({"exact_columns": ("id", "id", "x")}, {"exact_columns": ["id", "x"]}),
        ({"unique_columns": ("id", ("id", "x"))}, {"unique_columns": ["id", ["id", "x"]]}),
        ({"require_metrics": {"quality"}}, {"require_metrics": ["quality"]}),
        ({"max_value": {"x": Fraction(1, 10)}}, {"max_value": {"x": 0.1}}),
        ({"max_value": {"x": Decimal("1E+2")}}, {"max_value": {"x": 100}}),
        ({"max_value": {"id": np.int64(5)}}, {"max_value": {"id": 5}}),
        # `Fraction` takes a numpy float from Python 3.14 on, and this one was
        # refused there as a bound a float cannot hold.
        ({"max_value": {"x": np.float32(0.1)}}, {"max_value": {"x": float(np.float32(0.1))}}),
        ({"min_value": {"x": -0.0}}, {"min_value": {"x": 0}}),
        ({"max_null_percentage": np.float32(50)}, {"max_null_percentage": 50}),
        # A key names the column its `str()` spells.
        ({"max_value": {Decimal("1.00"): 5}}, {"max_value": {"1.00": 5}}),
        ({"max_null_count": {Decimal("1.00"): 5, 7: 1}}, {"max_null_count": {"1.00": 5, "7": 1}}),
        ({"max_date_age": {Limit.ONE: 5}}, {"max_date_age": {"1": 5}}),
        # The last of two keys that spell one column holds.
        (
            {"min_value": {"1": 10, 1: 0}, "max_value": {"1": 5}},
            {"min_value": {"1": 0}, "max_value": {"1": 5}},
        ),
    ],
)
def test_an_object_reads_as_the_plain_value(
    report: dp.ProfileReport, policy: dict[str, Any], plain: dict[str, Any]
) -> None:
    assert report.check(**policy).to_dict() == report.check(**plain).to_dict()


@pytest.mark.parametrize(
    ("policy", "shown"),
    [
        ({"min_rows": np.int64(3)}, repr(np.int64(3))),
        ({"min_rows": b"3"}, "b'3'"),
        ({"min_rows": 1.5}, "1.5"),
        ({"min_quality_score": Decimal("150.50")}, "150.5"),
        ({"min_quality_score": Decimal("NaN")}, "NaN"),
        ({"min_quality_score": float("inf")}, "inf"),
        ({"min_quality_score": Fraction(301, 3)}, "Fraction(301, 3)"),
        ({"scope": "it's\n"}, '"it\'s\\n"'),
        ({"require_columns": {"id"}}, "{'id'}"),
        ({"exact_columns": {"id"}}, "{'id'}"),
        ({"max_null_count": {"x": [1, None, {"a": True}]}}, "[1, None, {'a': True}]"),
    ],
)
def test_a_refused_object_is_shown(
    report: dp.ProfileReport, policy: dict[str, Any], shown: str
) -> None:
    with pytest.raises(ValueError) as caught:
        report.check(**policy)
    assert str(caught.value).endswith(f", got {shown}")


def test_bounds_are_held_against_the_last_spelling(report: dp.ProfileReport) -> None:
    policy: dict[str, Any] = {"min_value": {"1": 10}, "max_value": {"1": 20, 1: 5}}
    with pytest.raises(ValueError, match="cannot be satisfied"):
        report.check(**policy)


def test_a_key_that_must_be_text_is_shown_as_given(report: dp.ProfileReport) -> None:
    policy: dict[str, Any] = {"max_invalid_count": {Decimal("1.00"): 5}}
    with pytest.raises(ValueError, match=r"must be strings, got Decimal\('1\.00'\)"):
        report.check(**policy)


@pytest.mark.parametrize(
    "value",
    [0.1, 150.0, 1e15, 1e16, 1.5e300, 5e-324, 1e-4, 9.5e-5, 123456789.125, 2.0**52 + 0.5],
)
def test_a_float_is_shown_as_repr_writes_it(report: dp.ProfileReport, value: float) -> None:
    with pytest.raises(ValueError) as caught:
        report.check(min_quality_score=-value)
    assert str(caught.value).endswith(f", got {-value!r}")


def test_a_container_that_holds_itself_is_refused(report: dp.ProfileReport) -> None:
    loop: list[Any] = []
    loop.append(loop)
    with pytest.raises(ValueError, match="nested too deeply"):
        report.check(require_columns=loop)


def test_a_mapping_error_is_the_mappings_own(report: dp.ProfileReport) -> None:
    class Broken(UserDict):
        def items(self) -> Any:
            raise RuntimeError("no rows")

    with pytest.raises(RuntimeError, match="no rows"):
        report.check(max_null_count=Broken())
