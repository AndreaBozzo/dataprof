"""Exact column set gate rule without a baseline (#1675).

``tests/it/exact_columns.rs`` is the Rust twin. Here we also cover Python
in-memory inputs (dict, list of records, Arrow/pandas/polars when installed),
``python -m dataprof.check`` flags and policy files, JSON Schema validation,
and starter-policy / ``--write-policy`` stability.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
GATE_RESULT_SCHEMA = json.loads(
    (REPO_ROOT / "docs/schema/gate-result.v1.schema.json").read_text(encoding="utf-8")
)
POLICY_SCHEMA = json.loads(
    (REPO_ROOT / "docs/schema/quality-policy.v1.schema.json").read_text(encoding="utf-8")
)

ISSUE_CSV = b"order_id,amount,coupon_code\n1,5,X\n"


def _outcomes(result: dp.QualityGateResult) -> list[tuple[str, str | None, str, str]]:
    out = []
    for check in result.checks:
        if check.status != "not_evaluated":
            outcome = check.status
        else:
            assert check.reason is not None
            reason = check.reason["reason"]
            detail = check.reason.get("setting") or check.reason.get("gap")
            outcome = f"{reason}:{detail}" if detail else reason
        out.append((check.code, check.column, check.expected["comparison"], outcome))
    return out


def _without_settings(report: dp.ProfileReport) -> dp.ProfileReport:
    document = json.loads(report.to_json())
    del document["analysis_settings"]
    return dp.ProfileReport.from_json(json.dumps(document))


def _run_cli(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "dataprof.check", *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_issue_example_fails_on_coupon_code_and_passes_when_listed() -> None:
    report = dp.profile(ISSUE_CSV, format="csv")

    failed = report.check(exact_columns=["order_id", "amount"])
    assert failed.verdict == "fail"
    assert _outcomes(failed) == [
        ("exact_columns", "amount", "present", "passed"),
        ("exact_columns", "order_id", "present", "passed"),
        ("exact_columns", "coupon_code", "absent", "failed"),
    ]
    assert [v.column for v in failed.violations] == ["coupon_code"]
    assert "coupon_code" in str(failed)

    # Order is ignored.
    passed = report.check(exact_columns=["coupon_code", "amount", "order_id"])
    assert passed.verdict == "pass"
    assert passed.violations == []


def test_missing_and_extra_columns_in_stable_order() -> None:
    report = dp.profile(b"z_extra,a_extra,keep\n1,2,3\n", format="csv")
    result = report.check(exact_columns=["m_miss", "keep", "a_miss"])
    assert result.verdict == "fail"
    assert _outcomes(result) == [
        ("exact_columns", "a_miss", "present", "failed"),
        ("exact_columns", "keep", "present", "passed"),
        ("exact_columns", "m_miss", "present", "failed"),
        ("exact_columns", "a_extra", "absent", "failed"),
        ("exact_columns", "z_extra", "absent", "failed"),
    ]


def test_capped_undeclared_records_1469_never_pass() -> None:
    rows: list[dict[str, Any]] = [{"id": 1}, {"id": 2, "price": 9}]
    capped = dp.profile(rows, max_rows=1)
    assert capped.columns_declared is False

    # Read columns match exact_columns, but row 2 has `price`: must be inconclusive.
    matching = capped.check(exact_columns=["id"])
    assert matching.verdict == "inconclusive"
    assert _outcomes(matching) == [
        ("exact_columns", "id", "present", "passed"),
        ("exact_columns", None, "absent", "evidence_incomplete:truncated"),
    ]

    # Missing declared column could sit in unread records: inconclusive, not fail.
    missing = capped.check(exact_columns=["id", "price"])
    assert missing.verdict == "inconclusive"
    assert _outcomes(missing) == [
        ("exact_columns", "id", "present", "passed"),
        ("exact_columns", "price", "present", "evidence_incomplete:truncated"),
        ("exact_columns", None, "absent", "evidence_incomplete:truncated"),
    ]

    # An extra column witnessed in row 1 conclusively fails even under a cap.
    capped_extra = dp.profile(
        [{"id": 1, "coupon_code": "X"}, {"id": 2, "price": 9}],
        max_rows=1,
    )
    witnessed = capped_extra.check(exact_columns=["id", "price"])
    assert witnessed.verdict == "fail"
    assert _outcomes(witnessed) == [
        ("exact_columns", "id", "present", "passed"),
        ("exact_columns", "price", "present", "evidence_incomplete:truncated"),
        ("exact_columns", "coupon_code", "absent", "failed"),
        ("exact_columns", None, "absent", "evidence_incomplete:truncated"),
    ]

    # Full read decides cleanly.
    full = dp.profile(rows)
    assert full.check(exact_columns=["id", "price"]).verdict == "pass"
    assert full.check(exact_columns=["id"]).verdict == "fail"


def test_projection_never_silently_passes() -> None:
    projected = dp.profile(ISSUE_CSV, format="csv", columns=["order_id", "amount"])
    result = projected.check(exact_columns=["order_id", "amount"])
    assert result.verdict == "inconclusive"
    assert _outcomes(result) == [
        ("exact_columns", "amount", "present", "passed"),
        ("exact_columns", "order_id", "present", "passed"),
        ("exact_columns", None, "absent", "column_not_profiled"),
    ]

    # Extra column already in projection still fails.
    extra = projected.check(exact_columns=["order_id"])
    assert extra.verdict == "fail"
    assert [v.column for v in extra.violations] == ["amount"]

    # Explicit observed scope checks only the profiled columns.
    assert projected.check(exact_columns=["order_id", "amount"], scope="observed").verdict == "pass"

    # Unrecorded column selection also refuses to pass.
    unrecorded = _without_settings(dp.profile(ISSUE_CSV, format="csv"))
    res_unrec = unrecorded.check(exact_columns=["order_id", "amount", "coupon_code"])
    assert res_unrec.verdict == "inconclusive"
    assert _outcomes(res_unrec)[-1] == (
        "exact_columns",
        None,
        "absent",
        "setting_unrecorded:columns",
    )


def test_validation_empty_duplicates_and_non_strings() -> None:
    report = dp.profile(ISSUE_CSV, format="csv")

    with pytest.raises(ValueError, match="exact_columns must list at least one column name"):
        report.check(exact_columns=[])
    with pytest.raises(ValueError, match="exact_columns must list at least one column name"):
        report.check(min_rows=1, exact_columns=[])

    for bad in ("order_id", [1], 1, {"order_id"}, (name for name in ["order_id"])):
        with pytest.raises(ValueError, match="exact_columns must be a list of column names"):
            kwargs: dict[str, Any] = {"exact_columns": bad}
            report.check(**kwargs)

    # Duplicate names deduplicate cleanly.
    dedup = report.check(exact_columns=["order_id", "order_id", "amount", "coupon_code"])
    assert dedup.verdict == "pass"
    assert len(dedup.checks) == 3

    # None leaves exact_columns unset.
    assert report.check(min_rows=1, exact_columns=None).verdict == "pass"


def test_contradictory_require_columns_and_baseline_rules() -> None:
    with_coupon = dp.profile(ISSUE_CSV, format="csv")
    without_coupon = dp.profile(b"order_id,amount\n1,5\n", format="csv")

    assert (
        without_coupon.check(
            require_columns=["coupon_code"], exact_columns=["order_id", "amount"]
        ).verdict
        == "fail"
    )
    assert (
        with_coupon.check(
            require_columns=["coupon_code"], exact_columns=["order_id", "amount"]
        ).verdict
        == "fail"
    )

    # Next to a baseline with forbid_added_columns.
    combined = with_coupon.check(
        baseline=without_coupon,
        exact_columns=["order_id", "amount"],
        forbid_added_columns=True,
    )
    assert combined.verdict == "fail"
    assert [(c.code, c.column) for c in combined.violations] == [
        ("exact_columns", "coupon_code"),
        ("forbid_added_column", "coupon_code"),
    ]

    # First run with allow_missing_baseline=True: exact_columns still fails.
    first_run = with_coupon.check(
        allow_missing_baseline=True,
        exact_columns=["order_id", "amount"],
        forbid_added_columns=True,
    )
    assert first_run.verdict == "fail"
    assert [(c.code, c.column, c.status) for c in first_run.checks] == [
        ("exact_columns", "amount", "passed"),
        ("exact_columns", "order_id", "passed"),
        ("exact_columns", "coupon_code", "failed"),
        ("forbid_added_column", None, "not_applicable"),
    ]


def test_header_only_and_duplicate_headers() -> None:
    header_only = dp.profile(b"order_id,amount\n", format="csv")
    assert header_only.rows == 0
    assert header_only.check(exact_columns=["order_id", "amount"]).verdict == "pass"
    assert header_only.check(exact_columns=["order_id"]).verdict == "fail"

    with pytest.raises(ValueError, match="(?i)duplicate"):
        dp.profile(b"order_id,amount,order_id\n1,5,2\n", format="csv")


def test_groups_and_group_by() -> None:
    report = dp.profile(
        b"region,order_id,amount\nEU,1,10\nUS,2,20\n", format="csv", group_by="region"
    )
    with pytest.raises(ValueError, match="groups does not take exact_columns"):
        report.check(groups={"exact_columns": ["order_id"]})

    passed = report.check(
        exact_columns=["region", "order_id", "amount"],
        groups={"min_rows": 1},
    )
    assert passed.verdict == "pass"

    failed = report.check(
        exact_columns=["region", "order_id"],
        groups={"min_rows": 1},
    )
    assert failed.verdict == "fail"
    assert [v.column for v in failed.violations] == ["amount"]


def test_starter_policy_and_write_policy_unchanged(tmp_path: Path) -> None:
    src = tmp_path / "orders.csv"
    src.write_bytes(ISSUE_CSV)
    report = dp.profile(src)
    starter = report.starter_policy()
    assert "exact_columns" not in starter

    baseline = tmp_path / "baseline.json"
    report.save(baseline)
    written = tmp_path / "derived.json"
    proc = _run_cli(str(src), "--baseline", str(baseline), "--write-policy", str(written))
    assert proc.returncode == 0, proc.stderr
    derived = json.loads(written.read_text(encoding="utf-8"))
    assert "exact_columns" not in derived
    assert derived == starter


def test_cross_format_parity(tmp_path: Path) -> None:
    csv_report = dp.profile(ISSUE_CSV, format="csv")
    json_report = dp.profile(b'[{"order_id": 1, "amount": 5, "coupon_code": "X"}]', format="json")
    jsonl_report = dp.profile(b'{"order_id": 1, "amount": 5, "coupon_code": "X"}\n', format="jsonl")
    dict_report = dp.profile({"order_id": [1], "amount": [5], "coupon_code": ["X"]})

    reports: dict[str, dp.ProfileReport] = {
        "csv": csv_report,
        "json": json_report,
        "jsonl": jsonl_report,
        "dict": dict_report,
    }

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq

        table = pa.table({"order_id": [1], "amount": [5], "coupon_code": ["X"]})
        pq_path = tmp_path / "orders.parquet"
        pq.write_table(table, pq_path)
        reports["parquet"] = dp.profile(pq_path)
        reports["arrow"] = dp.profile(table)
    except ImportError:
        pass

    expected = [
        ("exact_columns", "missing", "present", "failed"),
        ("exact_columns", "order_id", "present", "passed"),
        ("exact_columns", "amount", "absent", "failed"),
        ("exact_columns", "coupon_code", "absent", "failed"),
    ]
    for label, report in reports.items():
        res = report.check(exact_columns=["order_id", "missing"])
        assert res.verdict == "fail", label
        assert _outcomes(res) == expected, label


def test_cli_flags_policy_file_and_schemas(tmp_path: Path) -> None:
    jsonschema = pytest.importorskip("jsonschema")
    gate_validator = jsonschema.Draft202012Validator(GATE_RESULT_SCHEMA)
    policy_validator = jsonschema.Draft202012Validator(POLICY_SCHEMA)

    src = tmp_path / "orders.csv"
    src.write_bytes(ISSUE_CSV)

    # CLI flags: fails on coupon_code, passes when listed.
    fail_proc = _run_cli(
        str(src), "--exact-column", "order_id", "--exact-column", "amount", "--json"
    )
    assert fail_proc.returncode == 1, fail_proc.stderr
    fail_doc = json.loads(fail_proc.stdout)
    assert list(gate_validator.iter_errors(fail_doc)) == []
    assert fail_doc["verdict"] == "fail"
    assert [c["column"] for c in fail_doc["checks"] if c["status"] == "failed"] == ["coupon_code"]

    pass_proc = _run_cli(
        str(src),
        "--exact-column",
        "coupon_code",
        "--exact-column",
        "amount",
        "--exact-column",
        "order_id",
        "--json",
    )
    assert pass_proc.returncode == 0, pass_proc.stderr

    # Policy file: matches check(), and CLI flag overrides it.
    policy_doc = {"exact_columns": ["order_id", "amount"]}
    assert list(policy_validator.iter_errors(policy_doc)) == []
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(policy_doc), encoding="utf-8")

    file_proc = _run_cli(str(src), "--policy", str(policy_path), "--json")
    assert file_proc.returncode == 1, file_proc.stderr
    assert json.loads(file_proc.stdout) == dp.profile_file(src).check(policy=policy_path).to_dict()

    override_proc = _run_cli(
        str(src),
        "--policy",
        str(policy_path),
        "--exact-column",
        "order_id",
        "--exact-column",
        "amount",
        "--exact-column",
        "coupon_code",
    )
    assert override_proc.returncode == 0, override_proc.stderr

    # Older policy file without exact_columns loads as before; unknown key is refused.
    old_policy = tmp_path / "old.json"
    old_policy.write_text(json.dumps({"min_rows": 1}), encoding="utf-8")
    assert _run_cli(str(src), "--policy", str(old_policy)).returncode == 0

    bad_policy = tmp_path / "unknown.json"
    bad_policy.write_text(json.dumps({"exact_column": ["order_id"]}), encoding="utf-8")
    bad_proc = _run_cli(str(src), "--policy", str(bad_policy))
    assert bad_proc.returncode == 3
    assert "unknown policy keys: exact_column" in bad_proc.stdout + bad_proc.stderr
