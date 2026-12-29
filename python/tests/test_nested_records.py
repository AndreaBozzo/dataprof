"""A JSON document whose records sit under a key says so (#1513).

``{"meta": {...}, "records": [{...}, ...]}`` is one record under the JSON
grammar, so it profiled as one row, no finding was raised and a check passed on
a table it never read. ``report.nested_records`` names the arrays of objects a
document holds under its keys, and the ``nested_records`` finding reads it.

``tests/it/nested_records.rs`` is the Rust twin.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

RECORDS = [{"id": i, "v": i * 1.5} for i in range(100)]
WRAPPED = {"meta": {"n": 100}, "records": RECORDS}
GEOJSON = {
    "type": "FeatureCollection",
    "features": [{"type": "Feature", "properties": r, "geometry": None} for r in RECORDS],
}
NONE = {"arrays": 0}


def _one(pointer: str) -> dict[str, Any]:
    return {"arrays": 1, "largest": {"pointer": pointer, "records": 100}}


CASES = [
    ("wrapped", WRAPPED, _one("/records")),
    ("geojson", GEOJSON, _one("/features")),
    ("array", RECORDS, NONE),
    ("flat object", {"id": 1}, NONE),
]


def _verdict(report: dp.ProfileReport) -> str:
    return report.check(forbid_findings=["nested_records"]).verdict


def _outcome(report: dp.ProfileReport) -> str:
    """What `findings()` says of the rule: a flat summary has no `check()`."""
    result = report.findings()
    if any(finding.code == "nested_records" for finding in result):
        return "found"
    if any(rule["code"] == "nested_records" for rule in result.not_evaluated):
        return "unrecorded"
    return "clean"


def _write(tmp_path: Path, document: object, name: str = "data.json") -> Path:
    path = tmp_path / name
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


@pytest.mark.parametrize(
    ("document", "expected"),
    [case[1:] for case in CASES],
    ids=[case[0] for case in CASES],
)
def test_every_route_and_report_form_agrees(tmp_path, document, expected):
    path = _write(tmp_path, document)
    report = dp.profile(path)
    reports = {
        "file": report,
        "bytes": dp.profile(path.read_bytes(), format="json"),
        "selected column": dp.profile(path, columns=[next(iter(report.column_profiles))]),
        "json document": dp.ProfileReport.from_json(report.to_json()),
        "flat summary": dp.ProfileReport.from_dict(report.to_dict()),
        "flat summary twice": dp.ProfileReport.from_dict(
            dp.ProfileReport.from_dict(report.to_dict()).to_dict()
        ),
    }
    outcome = "clean" if expected == NONE else "found"
    wrong = [
        (route, loaded.nested_records, _outcome(loaded))
        for route, loaded in reports.items()
        if (loaded.nested_records, _outcome(loaded)) != (expected, outcome)
    ]
    assert wrong == []
    assert _verdict(report) == ("pass" if expected == NONE else "fail")


def test_input_that_is_not_a_json_document_is_not_asked(tmp_path):
    line = tmp_path / "one.jsonl"
    line.write_text('{"id": 1, "lines": [{"sku": 1}]}\n', encoding="utf-8")
    csv = tmp_path / "one.csv"
    csv.write_text("id\n1\n", encoding="utf-8")
    for report in (dp.profile(line), dp.profile(csv), dp.profile({"id": [1]})):
        for form in (report, dp.ProfileReport.from_dict(report.to_dict())):
            assert form.nested_records is None
            assert _outcome(form) == "clean"
        assert _verdict(report) == "pass"
        assert "nested_records" not in report.to_dict()["execution"]


def test_a_report_that_does_not_record_it_is_inconclusive(tmp_path):
    report = dp.profile(_write(tmp_path, WRAPPED))
    summary = report.to_dict()
    del summary["execution"]["nested_records"]
    document = json.loads(report.to_json())
    del document["execution"]["nested_records"]
    older = dp.ProfileReport.from_json(json.dumps(document))
    for loaded in (dp.ProfileReport.from_dict(summary), older):
        assert loaded.nested_records is None
        assert _outcome(loaded) == "unrecorded"
    assert _verdict(older) == "inconclusive"


def test_the_check_command_can_forbid_it(tmp_path):
    path = _write(tmp_path, WRAPPED)
    command = [sys.executable, "-m", "dataprof.check", str(path), "--max-null", "*=5"]
    assert subprocess.run(command, capture_output=True).returncode == 0
    forbidden = subprocess.run(
        [*command, "--forbid-finding", "nested_records"], capture_output=True, text=True
    )
    assert forbidden.returncode == 1, forbidden.stderr
    assert "nested_records" in forbidden.stdout + forbidden.stderr
