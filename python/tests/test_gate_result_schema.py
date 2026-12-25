"""The gate result documents Python writes, against the committed schema (#1135)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
BASE = b"id,amount,note\n1,10,a\n2,20,b\n3,30,c\n4,40,d\n"
NEXT = b"id,amount,extra\n1,ten,x\n1,ten,y\n3,30,z\n"


@pytest.fixture(scope="module")
def validator() -> Any:
    path = REPO_ROOT / "docs/schema/gate-result.v1.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def _results() -> dict[str, dp.QualityGateResult]:
    keys = [["id", "amount"]]
    base = dp.profile(BASE, format="csv", unique_keys=keys, value_counts=["amount"])
    following = dp.profile(NEXT, format="csv", unique_keys=keys, value_counts=["amount"])
    rules: dict[str, Any] = {
        "max_row_count_drop": 50,
        "max_quality_score_drop": 5,
        "max_null_count_increase": 0,
        "forbid_removed_columns": True,
        "unique_columns": ["id", ["id", "amount"]],
        "max_invalid_percentage": {"amount": 0},
        "max_invalid_count": {"amount": 0},
        "column_types": {"amount": "integer"},
        "allowed_values": {"amount": [10, 20, 30, 40]},
        "forbid_new_values": ["amount"],
    }
    return {
        "pass": base.check(min_rows=1),
        "fail": base.check(min_rows=100),
        "inconclusive": base.check(max_null_count={"absent": 0}),
        "forbidden finding": following.check(forbid_findings=["partial_scan", "key_duplicates"]),
        "baseline pass": base.check(baseline=base, **rules),
        "baseline fail": following.check(baseline=base, **rules),
        "baseline inconclusive": following.check(
            baseline=base, max_null_count_increase={"extra": 0}
        ),
        "first run": base.check(allow_missing_baseline=True, **rules),
    }


def test_python_documents_validate_and_carry_the_version(validator: Any) -> None:
    results = _results()
    verdicts = {(result.verdict, result.baseline is not None) for result in results.values()}
    assert {(v, b) for v in ("pass", "fail", "inconclusive") for b in (True, False)} <= verdicts
    wrong = []
    for name, result in results.items():
        document = json.loads(result.to_json())
        if next(iter(document)) != "schema_version":
            wrong.append(f"{name}: starts with {next(iter(document))!r}")
        if document["schema_version"] != dp.GATE_RESULT_SCHEMA_VERSION:
            wrong.append(f"{name}: version {document['schema_version']!r}")
        wrong += [f"{name}: {e.json_path}: {e.message}" for e in validator.iter_errors(document)]
    assert not wrong, "\n".join(wrong)


def test_the_python_document_is_the_rust_one() -> None:
    from dataprof import _gate
    from dataprof._dataprof import QualityPolicy

    report = dp.profile(BASE, format="csv")
    native = json.loads(
        report._native_report.quality_gate_json(
            QualityPolicy({"min_rows": 1, "unique_columns": ["id"]})
        )
    )
    assert native["schema_version"] == dp.GATE_RESULT_SCHEMA_VERSION
    # A version other than this build's shows the value is read, not assumed.
    native["schema_version"] += 1
    assert _gate._result_from_document(native).to_dict() == native


def test_the_entrypoint_writes_valid_results(tmp_path: Path, validator: Any) -> None:
    for name, data in (("a", BASE), ("b", NEXT)):
        (tmp_path / f"{name}.csv").write_bytes(data)

    def run(*sources: str) -> dict[str, Any]:
        command = [sys.executable, "-m", "dataprof.check", *sources, "--min-rows", "4", "--json"]
        output = subprocess.run(command, cwd=tmp_path, capture_output=True, check=False)
        return json.loads(output.stdout)

    documents = [run("a.csv")]
    documents += [source["result"] for source in run("a.csv", "b.csv")["sources"]]
    assert [document["verdict"] for document in documents] == ["pass", "pass", "fail"]
    for document in documents:
        validator.validate(document)
