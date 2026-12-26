"""Automatic exact distinct limits for unique columns in `python -m dataprof.check` (#1673)."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pytest

try:
    import dataprof as dp
    from dataprof._api import _UniqueCountLimits
    from dataprof.check import __main__ as cli
except ImportError:
    pytest.skip("dataprof native extension not built", allow_module_level=True)

AUTO_LIMIT = 10_000_000
OVER_MILLION = 1_200_000
OVER_MILLION_FAST = 1_050_000


def _write_int_csv(path: Path, distinct: int, *, repeated: int = 0) -> Path:
    chunk = 200_000
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        handle.write("order_id\n")
        for start in range(0, distinct, chunk):
            end = min(start + chunk, distinct)
            handle.write("\n".join(str(i) for i in range(start, end)) + "\n")
        for i in range(repeated):
            handle.write(f"{i}\n")
    return path


def _write_int_jsonl(path: Path, distinct: int, *, repeated: int = 0) -> Path:
    chunk = 200_000
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        # Leading fieldless object exercises late key discovery on JSONL.
        handle.write("{}\n")
        for start in range(0, distinct, chunk):
            end = min(start + chunk, distinct)
            handle.write("\n".join(f'{{"order_id":{i}}}' for i in range(start, end)) + "\n")
        for i in range(repeated):
            handle.write(f'{{"order_id":{i}}}\n')
    return path


def _write_small_sources(tmp_path: Path) -> dict[str, Path]:
    csv_path = tmp_path / "sample.csv"
    csv_path.write_text("id,val\n1,a\n2,b\n3,c\n", encoding="utf-8")

    rows = [
        {"id": 1, "val": "a", "meta": {"k": 1}},
        {"id": 2, "val": "b", "meta": {"k": 2}},
        {"id": 3, "val": "c", "meta": {"k": 3}},
    ]
    json_path = tmp_path / "sample.json"
    json_path.write_text(json.dumps(rows), encoding="utf-8")

    jsonl_path = tmp_path / "sample.jsonl"
    jsonl_path.write_text("{}\n" + "\n".join(map(json.dumps, rows)) + "\n", encoding="utf-8")

    sources = {"csv": csv_path, "json": json_path, "jsonl": jsonl_path}
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError:
        pass
    else:
        pq_path = tmp_path / "sample.parquet"
        table = pa.table(
            {
                "id": [1, 2, 3],
                "val": ["a", "b", "c"],
                "meta": [{"k": 1}, {"k": 2}, {"k": 3}],
            }
        )
        pq.write_table(table, pq_path)
        sources["parquet"] = pq_path
    return sources


def test_constant_is_ten_million() -> None:
    assert cli._AUTO_UNIQUE_COUNT_EXACT_LIMIT == AUTO_LIMIT  # ty: ignore[missing-attribute]


def test_decides_1_2m_distinct_and_single_repeat_with_flag_and_policy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    distinct_csv = _write_int_csv(tmp_path / "distinct_1_2m.csv", OVER_MILLION)
    repeat_csv = _write_int_csv(tmp_path / "repeat_1_2m.csv", OVER_MILLION, repeated=1)
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps({"unique_columns": ["order_id"]}), encoding="utf-8")
    report_path = tmp_path / "report.json"

    # Distinct with --unique-column flag and --report
    assert (
        cli.main(
            [
                str(distinct_csv),
                "--unique-column",
                "order_id",
                "--report",
                str(report_path),
                "--json",
            ]
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["verdict"] == "pass"
    assert out["checks"][0]["observed"] == 0
    saved = dp.ProfileReport.load(report_path)
    assert saved.analysis_settings is not None
    assert saved.analysis_settings["unique_count_exact_limits"] == {"order_id": AUTO_LIMIT}

    # Distinct with --policy
    assert cli.main([str(distinct_csv), "--policy", str(policy_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    # Single repeat with --unique-column flag
    assert cli.main([str(repeat_csv), "--unique-column", "order_id", "--json"]) == 1
    fail_flag = json.loads(capsys.readouterr().out)
    assert fail_flag["verdict"] == "fail"
    assert fail_flag["checks"][0]["observed"] == 1

    # Single repeat with --policy
    assert cli.main([str(repeat_csv), "--policy", str(policy_path), "--json"]) == 1
    fail_policy = json.loads(capsys.readouterr().out)
    assert fail_policy["verdict"] == "fail"
    assert fail_policy["checks"][0]["observed"] == 1


def test_decides_over_one_million_on_parquet_and_jsonl_routes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # JSONL exercises StreamingColumnCollection (shared with JSON) and late key discovery.
    jsonl_distinct = _write_int_jsonl(tmp_path / "distinct.jsonl", OVER_MILLION_FAST)
    assert cli.main([str(jsonl_distinct), "--unique-column", "order_id", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    jsonl_repeat = _write_int_jsonl(tmp_path / "repeat.jsonl", OVER_MILLION_FAST, repeated=1)
    assert cli.main([str(jsonl_repeat), "--unique-column", "order_id", "--json"]) == 1
    doc = json.loads(capsys.readouterr().out)
    assert doc["verdict"] == "fail"
    assert doc["checks"][0]["observed"] == 1

    # Parquet exercises RecordBatchAnalyzer.
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    pq_distinct = tmp_path / "distinct.parquet"
    pq.write_table(pa.table({"order_id": pa.array(range(OVER_MILLION_FAST))}), pq_distinct)
    assert cli.main([str(pq_distinct), "--unique-column", "order_id", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    pq_repeat = tmp_path / "repeat.parquet"
    ids = [*range(OVER_MILLION_FAST), 0]
    pq.write_table(pa.table({"order_id": pa.array(ids)}), pq_repeat)
    assert cli.main([str(pq_repeat), "--unique-column", "order_id", "--json"]) == 1
    doc_pq = json.loads(capsys.readouterr().out)
    assert doc_pq["verdict"] == "fail"
    assert doc_pq["checks"][0]["observed"] == 1


def test_past_automatic_ceiling_stays_inconclusive_with_current_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(cli, "_AUTO_UNIQUE_COUNT_EXACT_LIMIT", 20)
    at_limit = _write_int_csv(tmp_path / "at_limit.csv", 20)
    over_limit = _write_int_csv(tmp_path / "over_limit.csv", 21)

    assert cli.main([str(at_limit), "--unique-column", "order_id", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    assert cli.main([str(over_limit), "--unique-column", "order_id", "--json"]) == 2
    out = json.loads(capsys.readouterr().out)
    check = out["checks"][0]
    assert out["verdict"] == "inconclusive"
    assert check["reason"] == "approximate_count"
    assert "The configured limit was 20." in check["message"]
    assert 'unique_count_exact_limits={ "order_id": 21 }' in check["message"]


def test_explicit_limit_flag_wins_in_both_directions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    csv_path = _write_int_csv(tmp_path / "ten.csv", 10)
    report_path = tmp_path / "report.json"

    # Explicit smaller than automatic (5 < 10_000_000): spills -> inconclusive.
    assert (
        cli.main(
            [
                str(csv_path),
                "--unique-column",
                "order_id",
                "--unique-count-exact-limit",
                "order_id=5",
                "--report",
                str(report_path),
                "--json",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["verdict"] == "inconclusive"
    saved = dp.ProfileReport.load(report_path)
    assert saved.analysis_settings is not None
    assert saved.analysis_settings["unique_count_exact_limits"] == {"order_id": 5}

    # Explicit larger than automatic (15_000_000 > 10_000_000): recorded as 15_000_000.
    assert (
        cli.main(
            [
                str(csv_path),
                "--unique-column",
                "order_id",
                "--unique-count-exact-limit",
                "order_id=15000000",
                "--report",
                str(report_path),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"
    saved = dp.ProfileReport.load(report_path)
    assert saved.analysis_settings is not None
    assert saved.analysis_settings["unique_count_exact_limits"] == {"order_id": 15_000_000}

    # Explicit larger than a lowered automatic ceiling decides where automatic spills.
    monkeypatch.setattr(cli, "_AUTO_UNIQUE_COUNT_EXACT_LIMIT", 5)
    assert (
        cli.main(
            [
                str(csv_path),
                "--unique-column",
                "order_id",
                "--unique-count-exact-limit",
                "order_id=10",
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    # Explicit limit on an absent column still fails with exit 3.
    assert (
        cli.main(
            [
                str(csv_path),
                "--unique-column",
                "missing",
                "--unique-count-exact-limit",
                "missing=5",
                "--json",
            ]
        )
        == 3
    )
    err = json.loads(capsys.readouterr().out)["error"]
    assert err["kind"] == "input"
    assert "absent from the source" in err["message"]


def test_absent_nested_and_excluded_columns_match_today_across_formats(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sources = _write_small_sources(tmp_path)
    report_path = tmp_path / "report.json"

    for fmt, path in sources.items():
        # Small present column: --json matches library check() without limits,
        # while --report records the automatic limit.
        assert (
            cli.main([str(path), "--unique-column", "id", "--report", str(report_path), "--json"])
            == 0
        )
        cli_doc = json.loads(capsys.readouterr().out)
        lib_doc = dp.profile_file(path).check(unique_columns=["id"]).to_dict()
        assert cli_doc == lib_doc, fmt
        saved = dp.ProfileReport.load(report_path)
        assert saved.analysis_settings is not None
        assert saved.analysis_settings["unique_count_exact_limits"] == {"id": AUTO_LIMIT}, fmt

        # Absent column: inconclusive (exit 2), exact same JSON, nothing recorded.
        assert (
            cli.main(
                [str(path), "--unique-column", "missing", "--report", str(report_path), "--json"]
            )
            == 2
        )
        absent_doc = json.loads(capsys.readouterr().out)
        expected_absent = dp.profile_file(path).check(unique_columns=["missing"]).to_dict()
        assert absent_doc == expected_absent, fmt
        saved = dp.ProfileReport.load(report_path)
        assert saved.analysis_settings is not None
        assert "unique_count_exact_limits" not in saved.analysis_settings, fmt

        # Nested column and nested dot-path on formats that hold containers.
        if fmt in ("json", "jsonl", "parquet"):
            for col in ("meta", "meta.k"):
                assert (
                    cli.main(
                        [
                            str(path),
                            "--unique-column",
                            col,
                            "--report",
                            str(report_path),
                            "--json",
                        ]
                    )
                    == 2
                )
                nested_doc = json.loads(capsys.readouterr().out)
                expected_nested = dp.profile_file(path).check(unique_columns=[col]).to_dict()
                assert nested_doc == expected_nested, (fmt, col)
                saved = dp.ProfileReport.load(report_path)
                assert saved.analysis_settings is not None
                assert "unique_count_exact_limits" not in saved.analysis_settings, (fmt, col)

        # Excluded column (via projection): no error, not recorded, column_not_profiled.
        projected = dp.profile_file(
            path,
            columns=["val"],
            unique_count_exact_limits=_UniqueCountLimits({}, {"id": AUTO_LIMIT}),
        )
        assert projected.analysis_settings is not None
        assert "unique_count_exact_limits" not in projected.analysis_settings, fmt
        gate = projected.check(unique_columns=["id"])
        assert gate.verdict == "inconclusive", fmt
        assert gate.checks[0].reason == {"reason": "column_not_profiled"}, fmt


def test_baseline_rules_diagnostics_promotion_and_starter_policy_unchanged_for_small_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def write_series(path: Path, rows: int, start: date) -> Path:
        lines = ["id,day,status,amount"]
        for i in range(rows):
            d = (start + timedelta(days=i)).isoformat()
            status = "open" if i % 2 == 0 else "closed"
            lines.append(f"{i + 1},{d},{status},{10.0 + i:.2f}")
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return path

    base_csv = write_series(tmp_path / "base.csv", 60, date(2026, 1, 1))
    curr_csv = write_series(tmp_path / "curr.csv", 60, date(2026, 1, 1))
    baseline_path = tmp_path / "baseline.json"
    promoted_path = tmp_path / "promoted.json"
    policy_path = tmp_path / "policy.json"

    # Saved baseline without unique_count_exact_limits (pre-change report).
    old_baseline = dp.profile_file(
        base_csv,
        value_counts={"status": 64},
        reference_date="2026-04-01",
    )
    assert old_baseline.analysis_settings is not None
    assert "unique_count_exact_limits" not in old_baseline.analysis_settings
    old_baseline.save(baseline_path)

    policy: dict[str, Any] = {
        "unique_columns": ["id"],
        "max_quality_score_drop": 5.0,
        "max_dimension_score_drops": {"completeness": 5.0, "uniqueness": 5.0},
        "max_null_percentage_increase": {"*": 1.0},
        "max_null_count_increase": {"id": 0},
        "max_distinct_drop": {"id": 0.0, "*": 5.0},
        "max_row_count_drop": 5.0,
        "max_row_count_growth": 5.0,
        "forbid_removed_columns": True,
        "forbid_added_columns": True,
        "forbid_value_changes": ["status"],
        "forbid_new_values": ["status"],
        "forbid_date_regression": ["day"],
        "max_date_lag_increase": {"day": 5},
        "max_unchanged_days": 10,
    }
    policy_path.write_text(json.dumps(policy), encoding="utf-8")

    rc = cli.main(
        [
            str(curr_csv),
            "--policy",
            str(policy_path),
            "--baseline",
            str(baseline_path),
            "--reference-date",
            "2026-04-01",
            "--promote",
            str(promoted_path),
            "--json",
        ]
    )
    assert rc == 0
    cli_doc = json.loads(capsys.readouterr().out)
    expected_doc = (
        dp.profile_file(curr_csv, value_counts={"status": 64}, reference_date="2026-04-01")
        .check(baseline=old_baseline, **policy)
        .to_dict()
    )

    def strip_report_b_ids(doc: dict[str, Any]) -> dict[str, Any]:
        copied = json.loads(json.dumps(doc))
        report_b = copied["baseline"]["reports"]["b"]
        report_b.pop("id", None)
        report_b.pop("timestamp", None)
        return copied

    assert strip_report_b_ids(cli_doc) == strip_report_b_ids(expected_doc)
    assert cli_doc["baseline"]["diagnostics"] == []

    promoted = dp.ProfileReport.load(promoted_path)
    assert promoted.analysis_settings is not None
    assert promoted.analysis_settings["unique_count_exact_limits"] == {"id": AUTO_LIMIT}

    # Starter policy with --write-policy: policy file stays unchanged, --json matches,
    # and the report records the automatic limit for starter-derived unique columns.
    written_policy = tmp_path / "starter.json"
    starter_report = tmp_path / "starter_report.json"
    rc_starter = cli.main(
        [
            str(curr_csv),
            "--baseline",
            str(baseline_path),
            "--reference-date",
            "2026-04-01",
            "--write-policy",
            str(written_policy),
            "--report",
            str(starter_report),
            "--json",
        ]
    )
    assert rc_starter == 0
    starter_doc = json.loads(capsys.readouterr().out)
    derived = json.loads(written_policy.read_text(encoding="utf-8"))
    assert derived == old_baseline.starter_policy()
    assert "unique_count_exact_limits" not in derived
    expected_starter = (
        dp.profile_file(curr_csv, reference_date="2026-04-01")
        .check(baseline=old_baseline, **derived)
        .to_dict()
    )
    assert strip_report_b_ids(starter_doc) == strip_report_b_ids(expected_starter)
    saved_starter = dp.ProfileReport.load(starter_report)
    assert saved_starter.analysis_settings is not None
    assert saved_starter.analysis_settings["unique_count_exact_limits"] == {
        col: AUTO_LIMIT for col in derived["unique_columns"]
    }


def test_several_sources_grouped_policy_and_composite_key_groups(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    # Multi-source: one file has the unique column, another lacks it.
    has_id = tmp_path / "has_id.csv"
    has_id.write_text("id,v\n1,a\n2,b\n", encoding="utf-8")
    no_id = tmp_path / "no_id.csv"
    no_id.write_text("other,v\n1,a\n2,b\n", encoding="utf-8")

    assert cli.main([str(has_id), str(no_id), "--unique-column", "id", "--json"]) == 2
    multi = json.loads(capsys.readouterr().out)
    assert multi["verdict"] == "inconclusive"
    by_name = {Path(item["path"]).name: item for item in multi["sources"]}
    assert by_name["has_id.csv"]["result"]["verdict"] == "pass"
    assert by_name["no_id.csv"]["result"]["verdict"] == "inconclusive"
    assert by_name["no_id.csv"]["result"]["checks"][0]["reason"] == "column_not_profiled"

    # The automatic limit covers the table. A group keeps its own cap of 10,000, or
    # memory would grow with the rows of every group.
    grouped = tmp_path / "grouped.csv"
    grouped.write_text(
        "region,order_id\n" + "".join(f"EMEA,{i}\n" for i in range(12_000)), encoding="utf-8"
    )
    group_policy = tmp_path / "group_policy.json"
    group_policy.write_text(
        json.dumps({"unique_columns": ["order_id"], "groups": {"unique_columns": ["order_id"]}}),
        encoding="utf-8",
    )
    command = [str(grouped), "--group-by", "region", "--policy", str(group_policy), "--json"]
    assert cli.main(command) == 2
    checks = json.loads(capsys.readouterr().out)["checks"]
    table, group = [check for check in checks if check["code"] == "unique_column"]
    assert table["status"] == "passed"
    assert group["reason"] == "approximate_count"
    assert "configured limit" not in group["message"]
    assert 'unique_count_exact_limits={ "order_id": 12000 }' in group["message"]

    # The explicit flag reaches the groups too.
    assert cli.main([*command, "--unique-count-exact-limit", "order_id=12000"]) == 0
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"

    # Absent column in groups.unique_columns stays inconclusive (not exit 3).
    missing_group_policy = tmp_path / "missing_group_policy.json"
    missing_group_policy.write_text(
        json.dumps({"groups": {"unique_columns": ["missing"]}}), encoding="utf-8"
    )
    assert (
        cli.main(
            [
                str(has_id),
                "--group-by",
                "v",
                "--policy",
                str(missing_group_policy),
                "--json",
            ]
        )
        == 2
    )
    assert json.loads(capsys.readouterr().out)["verdict"] == "inconclusive"

    # Column groups (--unique-key / nested list in unique_columns) stay out of scope:
    # they must not populate unique_count_exact_limits.
    report_path = tmp_path / "composite_report.json"
    assert (
        cli.main(
            [
                str(has_id),
                "--unique-key",
                "id,v",
                "--report",
                str(report_path),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["verdict"] == "pass"
    composite_report = dp.ProfileReport.load(report_path)
    assert composite_report.analysis_settings is not None
    assert "unique_count_exact_limits" not in composite_report.analysis_settings
