"""A gate rule over every column leaves a check when there is no column (#1473).

``tests/it/wildcard_rules_without_columns.rs`` is the Rust twin.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

NULL_RULES: dict[str, dict[str, Any]] = {
    "max_null_count": {"max_null_count": {"*": 0}},
    "max_null_percentage": {"max_null_percentage": {"*": 0}},
}
CHANGE_RULES: dict[str, dict[str, Any]] = {
    "max_null_percentage_increase": {"max_null_percentage_increase": {"*": 0}},
    "max_null_count_increase": {"max_null_count_increase": {"*": 0}},
    "max_distinct_drop": {"max_distinct_drop": {"*": 0}},
}


def _reason(check: Any) -> str | None:
    return check.reason["reason"] if check.reason else None


def _reports(tmp_path: Path) -> dict[str, Any]:
    csv = tmp_path / "empty.csv"
    csv.write_bytes(b"")
    jsonl = tmp_path / "empty.jsonl"
    jsonl.write_bytes(b"")
    return {
        "csv file": dp.profile(str(csv)),
        "jsonl file": dp.profile(str(jsonl)),
        "keyless jsonl bytes": dp.profile(b"{}\n{}\n", format="jsonl"),
    }


def test_null_rules_are_not_met_by_a_report_without_columns(tmp_path: Path) -> None:
    wrong = []
    for label, report in _reports(tmp_path).items():
        for code, rule in NULL_RULES.items():
            result = report.check(**rule)
            found = [(c.code, c.column, c.status, _reason(c)) for c in result.checks]
            if (result.verdict, found) != (
                "inconclusive",
                [(code, None, "not_evaluated", "not_assessed")],
            ):
                wrong.append((label, result.verdict, found))
    assert not wrong


def test_rows_before_the_first_key_do_not_pass(tmp_path: Path) -> None:
    path = tmp_path / "late.jsonl"
    path.write_text('{}\n{"a": null}\n', encoding="utf-8")
    for code, rule in NULL_RULES.items():
        capped = dp.profile(str(path), max_rows=1).check(**rule)
        assert capped.verdict == "inconclusive", code
        assert [(c.code, _reason(c)) for c in capped.checks] == [(code, "evidence_incomplete")]
        assert dp.profile(str(path)).check(**rule).verdict == "fail", code


@pytest.mark.parametrize("stored", [False, True], ids=["live", "reloaded"])
def test_change_rules_are_not_met_by_sharing_no_column(tmp_path: Path, stored: bool) -> None:
    empty = _reports(tmp_path)["csv file"]
    data = dp.profile({"a": [1, None], "b": [2, 3]})
    if stored:
        empty, data = (dp.ProfileReport.from_json(r.to_json()) for r in (empty, data))
    wrong = []
    for label, report, baseline, reason in (
        ("empty report", empty, data, "not_assessed"),
        ("empty baseline", data, empty, "not_in_baseline"),
        ("both empty", empty, empty, "not_assessed"),
    ):
        for code, rule in CHANGE_RULES.items():
            result = report.check(baseline=baseline, **rule)
            found = [(c.code, c.column, _reason(c)) for c in result.checks]
            if (result.verdict, found) != ("inconclusive", [(code, None, reason)]):
                wrong.append((label, result.verdict, found))
    assert not wrong
    added = empty.check(baseline=data, forbid_added_columns=True)
    assert [(c.code, c.status) for c in added.checks] == [("forbid_added_column", "passed")]
    removed = data.check(baseline=empty, forbid_removed_columns=True)
    assert [(c.code, _reason(c)) for c in removed.checks] == [
        ("forbid_removed_column", "not_in_baseline")
    ]


@pytest.mark.parametrize("suffix", [".csv", ".jsonl"])
def test_the_check_entrypoint_does_not_exit_zero_on_an_empty_file(
    tmp_path: Path, suffix: str
) -> None:
    path = tmp_path / f"empty{suffix}"
    path.write_bytes(b"")
    command = [sys.executable, "-m", "dataprof.check", str(path), "--max-null-count", "*=0"]
    run = subprocess.run([*command, "--json"], capture_output=True, text=True, check=False)
    assert run.returncode == 2, run.stderr
    document = json.loads(run.stdout)
    assert document["verdict"] == "inconclusive"
    assert len(document["checks"]) == 1
    text = subprocess.run(command, capture_output=True, text=True, check=False)
    assert text.returncode == 2
    assert "max_null_count" in text.stdout + text.stderr
