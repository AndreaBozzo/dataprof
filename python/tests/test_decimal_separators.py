"""Only numbers are checked for mixed decimal separators (#1552).

Through 0.15 every value was, so a column of sentences scored 0 on consistency.

``tests/it/decimal_separators.rs`` is the Rust twin.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

TEXT = [
    "Good value, fast shipping.",
    "It broke, sadly.",
    "Fine",
    "Arrived late.",
    "Small, but solid",
    "12 High St., Flat 4",
    "41.9,12.5",
    "v1.5",
]
NUMBERS = ["1.234,56", "2.345,67"]

# Values, and the (checked, failing) of the separator entry; None when absent.
CASES: dict[str, tuple[list[str], tuple[int, int] | None]] = {
    "text": (TEXT, None),
    "timestamps": (["2024-01-15T10:30:00.5", "2024-01-15T10:30:00,5", "1,5"], None),
    "both": (NUMBERS, (2, 2)),
    "minority": (["1,5", "3.5", "4.5"], (3, 1)),
    "numbers in text": (["1.234,56", "Fine, thanks.", "Good.", "Bad, again"], (1, 1)),
}


def _reports(values: list[str], tmp_path: Path) -> dict[str, Any]:
    body = "v\n" + "".join(f'"{value}"\n' for value in values)
    lines = "".join(json.dumps({"v": value}) + "\n" for value in values)
    csv, jsonl = tmp_path / "a.csv", tmp_path / "a.jsonl"
    csv.write_text(body, encoding="utf-8")
    jsonl.write_text(lines, encoding="utf-8")
    reports = {
        "csv": dp.profile(csv),
        "csv bytes": dp.profile(body.encode(), format="csv"),
        "jsonl": dp.profile(jsonl),
        "dict": dp.profile({"v": values}),
        "records": dp.profile([{"v": value} for value in values]),
    }
    if importlib.util.find_spec("pandas") is not None:
        import pandas as pd

        reports["pandas"] = dp.profile(pd.DataFrame({"v": values}))
    if importlib.util.find_spec("polars") is not None:
        import polars as pl

        reports["polars"] = dp.profile(pl.DataFrame({"v": values}))
    if importlib.util.find_spec("pyarrow") is not None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.table({"v": values})
        pq.write_table(table, tmp_path / "a.parquet")
        reports["arrow"] = dp.profile(table)
        reports["parquet"] = dp.profile(tmp_path / "a.parquet")
    return reports


def _entry(report: Any) -> tuple[int, int] | None:
    for entry in report.quality.consistency["contributions"]:
        if entry["component"] == "mixed_decimal_separators":
            return entry["checked"], entry["failing"]
    return None


@pytest.mark.parametrize("case", CASES)
def test_only_numbers_are_checked_on_every_route(case: str, tmp_path: Path) -> None:
    values, expected = CASES[case]
    found = {name: _entry(report) for name, report in _reports(values, tmp_path).items()}
    assert {name: entry for name, entry in found.items() if entry != expected} == {}


def test_text_scores_full_consistency(tmp_path: Path) -> None:
    for name, report in _reports(TEXT, tmp_path).items():
        scores = report.to_dict()["quality"]["dimension_scores"]
        assert scores["consistency"] == 100.0, name


def _legacy(report: Any, flat: bool, drop_contributions: bool = False) -> Any:
    """The report as 0.15 wrote it, in the native or the flat dialect."""
    document = report.to_dict() if flat else json.loads(report.to_json())
    assert document["metric_semantics"].pop("decimal_separator_values") == "numbers"
    quality = document["quality"] if flat else document["quality"]["metrics"]
    if drop_contributions:
        del quality["consistency"]["contributions"]
    if flat:
        return dp.ProfileReport.from_dict(document)
    return dp.ProfileReport.from_json(json.dumps(document))


def test_a_summary_with_a_score_and_no_consistency_block_is_not_comparable() -> None:
    report = dp.profile({"v": TEXT})
    document = report.to_dict()
    del document["metric_semantics"]["decimal_separator_values"]
    del document["quality"]["consistency"]
    baseline = dp.ProfileReport.from_dict(document)
    result = report.check(baseline=baseline, max_dimension_score_drops={"consistency": 0.0})
    (check,) = result.checks
    reason = {"reason": "definition_not_comparable", "definition": "decimal_separator_values"}
    assert (check.status, check.reason) == ("not_evaluated", reason)


@pytest.mark.parametrize("flat", [False, True], ids=["native", "flat"])
@pytest.mark.parametrize(
    ("values", "drop_contributions", "undecided"),
    [(TEXT, False, False), (NUMBERS, False, True), (TEXT, True, True)],
    ids=["no separator failure", "separator failure", "contributions unrecorded"],
)
def test_an_older_baseline(
    values: list[str], drop_contributions: bool, undecided: bool, flat: bool
) -> None:
    report = dp.profile({"v": values})
    baseline = _legacy(report, flat, drop_contributions)
    result = report.check(
        baseline=baseline,
        max_quality_score_drop=0.0,
        max_dimension_score_drops={"consistency": 0.0},
    )
    reason = {"reason": "definition_not_comparable", "definition": "decimal_separator_values"}
    expected = ("not_evaluated", reason) if undecided else ("passed", None)
    assert [(check.status, check.reason) for check in result.checks] == [expected, expected]
