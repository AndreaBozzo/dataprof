"""Text a source declares is numeric only when every value is a number (#1551)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from _profile_routes import DECLARED_TEXT, NAME, _routes

IDENTIFIERS = [str(30_000_000 + i) for i in range(1000)] + [f"PMC123{i}" for i in range(9)]
IDENTIFIERS.append("n/a-x")


def _types(tmp_path: Path, values: list[str]) -> dict[str, tuple[str, int | None]]:
    found = {}
    for name, route in _routes(tmp_path).items():
        column = route("c", values)[NAME]
        found[name] = (column.data_type, column.invalid_count)
    return found


def test_only_declared_text_keeps_mostly_numeric_identifiers_as_text(tmp_path: Path) -> None:
    pytest.importorskip("pandas", minversion="3")  # a `str` column is `object` before it
    expected = {True: ("string", None), False: ("float", 10)}
    found = _types(tmp_path, IDENTIFIERS)
    assert found == {name: expected[name in DECLARED_TEXT] for name in found}


def test_numbers_stored_as_text_are_numeric_on_every_route(tmp_path: Path) -> None:
    found = _types(tmp_path, ["1", "2.5", "3"] * 10)
    assert found == dict.fromkeys(found, ("float", 0))


def test_parquet_bytes_agree_with_the_file(tmp_path: Path) -> None:
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    path = tmp_path / "ids.parquet"
    pq.write_table(pa.table({"v": IDENTIFIERS}), path)
    column = dp.profile(path.read_bytes(), format="parquet")["v"]
    assert (column.data_type, column.invalid_count) == ("string", None)


@pytest.mark.parametrize(
    ("dtype", "expected"),
    [("string", "string"), ("str", "string"), ("object", "float"), ("category", "float")],
)
def test_a_pandas_dtype_that_names_no_value_type_declares_no_text(
    dtype: str, expected: str
) -> None:
    pd = pytest.importorskip("pandas", minversion="3")
    pytest.importorskip("pyarrow")
    column = dp.profile(pd.DataFrame({"v": pd.Series(IDENTIFIERS, dtype=dtype)}))["v"]
    assert (column.native_type, column.data_type) == ({"system": "pandas", "name": dtype}, expected)


def test_a_declared_string_passes_a_string_contract() -> None:
    pa = pytest.importorskip("pyarrow")
    result = dp.profile(pa.table({"v": IDENTIFIERS})).check(column_types={"v": "string"})
    assert result.verdict == "pass"


def test_a_numeric_rule_on_declared_text_never_passes_and_says_why() -> None:
    pa = pytest.importorskip("pyarrow")
    votes = [str(i) for i in range(1, 1941)] + ["x"] * 60
    report = dp.profile(pa.table({"votes": votes}))
    result = report.check(
        column_types={"votes": "integer"},
        max_invalid_percentage={"votes": 100},
        max_invalid_count={"votes": 2000},
        max_value={"votes": 10_000},
    )
    note = "its source declares text, and 60 of its 2000 non-null values are not numeric"
    assert {check.code: (check.status, note in check.message) for check in result.checks} == {
        "column_type": ("failed", True),
        "max_invalid_percentage": ("not_evaluated", True),
        "max_invalid_count": ("not_evaluated", True),
        "max_value": ("not_evaluated", True),
    }


@pytest.mark.parametrize("flat", [False, True], ids=["native", "flat"])
def test_the_typing_rule_is_recorded_and_optional(flat: bool) -> None:
    report = dp.profile({"v": ["1", "2"]})
    document: dict[str, Any] = report.to_dict() if flat else json.loads(report.to_json())
    assert document["metric_semantics"].pop("declared_text_typing") == "every_value_numeric"
    older = (
        dp.ProfileReport.from_dict(document)
        if flat
        else dp.ProfileReport.from_json(json.dumps(document))
    )
    semantics = older.metric_semantics
    assert semantics is not None
    assert "declared_text_typing" not in semantics
