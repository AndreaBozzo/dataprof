"""A capped list of records does not declare its columns (#1469)."""

from __future__ import annotations

import json
from typing import Any

import dataprof as dp
import pytest

ROWS: list[dict[str, Any]] = [{"id": 1}, {"id": 2, "price": 9}]
# A flat summary can only be the baseline of a check.
FORMS = ["live", "json"]
BASELINE_FORMS = [*FORMS, "summary"]


def _form(report: dp.ProfileReport, form: str) -> dp.ProfileReport:
    if form == "json":
        return dp.ProfileReport.from_json(report.to_json())
    if form == "summary":
        return dp.ProfileReport.from_dict(json.loads(json.dumps(report.to_dict())))
    return report


def _verdicts(report: dp.ProfileReport, baseline: dp.ProfileReport) -> tuple[str, str]:
    return (
        report.check(baseline=baseline, forbid_added_columns=True).verdict,
        report.check(require_columns=["price"]).verdict,
    )


@pytest.mark.parametrize("form", FORMS)
def test_a_capped_record_list_leaves_the_column_rules_undecided(form: str) -> None:
    base = dp.profile([{"id": 1}])
    capped = dp.profile(ROWS, max_rows=1)
    assert capped.columns_declared is False
    read = _form(capped, form)
    assert read.columns_declared is False
    assert _verdicts(read, base) == ("inconclusive", "inconclusive")
    payload = "\n".join(json.dumps(row) for row in ROWS).encode()
    same = dp.profile(payload, format="jsonl", max_rows=1)
    assert _verdicts(same, base) == ("inconclusive", "inconclusive")
    assert _verdicts(_form(dp.profile(ROWS), form), base) == ("fail", "pass")


@pytest.mark.parametrize("form", BASELINE_FORMS)
def test_a_capped_record_list_as_baseline_decides_no_added_column(form: str) -> None:
    baseline = _form(dp.profile(ROWS, max_rows=1), form)
    result = dp.profile(ROWS).check(baseline=baseline, forbid_added_columns=True)
    assert result.verdict == "inconclusive"


def _declared() -> dict[str, Any]:
    data = {"id": [1, 2], "note": ["a", "b"]}
    sources: dict[str, Any] = {"dict": data}
    try:
        import pandas as pd

        sources["pandas"] = pd.DataFrame(data)
    except ImportError:
        pass
    try:
        import polars as pl

        sources["polars"] = pl.DataFrame(data)
    except ImportError:
        pass
    try:
        import pyarrow as pa

        sources["arrow table"] = pa.table(data)
        sources["arrow batch"] = pa.record_batch(data)
    except ImportError:
        pass
    return sources


@pytest.mark.parametrize("form", FORMS)
def test_a_capped_frame_still_declares_its_columns(form: str) -> None:
    wrong = {}
    base = dp.profile({"id": [1], "note": ["a"]})
    for label, source in _declared().items():
        report = _form(dp.profile(source, max_rows=1), form)
        found = (report.columns_declared, *_verdicts(report, base))
        if found != (True, "pass", "fail"):
            wrong[label] = found
    assert not wrong


@pytest.mark.parametrize("form", BASELINE_FORMS)
def test_a_capped_frame_as_baseline_decides_an_added_column(form: str) -> None:
    wrong = {}
    current = dp.profile({"id": [1], "note": ["a"], "price": [9]})
    for label, source in _declared().items():
        baseline = _form(dp.profile(source, max_rows=1), form)
        result = current.check(baseline=baseline, forbid_added_columns=True)
        if (baseline.columns_declared, result.verdict) != (True, "fail"):
            wrong[label] = (baseline.columns_declared, result.verdict)
    assert not wrong


def test_a_stored_report_without_the_fact_reads_conservatively() -> None:
    base = dp.profile([{"id": 1}])
    document = json.loads(dp.profile(ROWS, max_rows=1).to_json())
    del document["data_source"]["columns_declared"]
    old = dp.ProfileReport.from_json(json.dumps(document))
    assert old.columns_declared is None
    assert _verdicts(old, base) == ("inconclusive", "inconclusive")

    summary = dp.profile(ROWS, max_rows=1).to_dict()
    del summary["columns_declared"]
    flat = dp.ProfileReport.from_dict(summary)
    assert dp.profile(ROWS).check(baseline=flat, forbid_added_columns=True).verdict == (
        "inconclusive"
    )


def test_a_source_of_another_kind_records_nothing() -> None:
    report = dp.profile(b"a\n1\n", format="csv")
    assert report.columns_declared is None
    assert "columns_declared" not in report.to_dict()


def test_a_wrong_type_is_refused() -> None:
    summary = dp.profile(ROWS).to_dict()
    summary["columns_declared"] = "yes"
    with pytest.raises(ValueError, match="columns_declared"):
        dp.ProfileReport.from_dict(summary)
