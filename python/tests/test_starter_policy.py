"""Tests for baseline-derived starter policies (#1528)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint


def _write_series_csv(path: Path, rows: int = 60, *, start: date = date(2026, 1, 1)) -> Path:
    lines = ["id,day,amount,note"]
    for i in range(rows):
        d = (start + timedelta(days=i)).isoformat()
        note = "" if i % 5 == 0 else f"ok-{i}"
        lines.append(f"{i + 1},{d},{10.5 + i * 0.25:.2f},{note}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_starter_policy_is_deterministic_and_covers_full_read_csv(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "series.csv", rows=60)
    baseline = dp.profile_file(csv_path)

    p1 = baseline.starter_policy()
    p2 = baseline.starter_policy()
    assert p1 == p2
    assert json.dumps(p1) == json.dumps(p2)

    assert p1["min_rows"] == 1
    assert p1["max_row_count_drop"] == 5.0
    assert p1["forbid_removed_columns"] is True
    assert p1["column_types"] == {
        "id": "integer",
        "day": "date",
        "amount": "float",
        "note": "string",
    }
    # Float column 'amount' is excluded from unique_columns even though all 60 values are distinct;
    # 'note' has nulls so it is also excluded.
    assert p1["unique_columns"] == ["id", "day"]
    assert p1["max_null_count_increase"] == {"id": 0, "day": 0}
    # The keys have the stricter count rule, and 'note' already holds nulls.
    assert p1["max_null_percentage_increase"] == {"amount": 5.0}
    assert p1["forbid_date_regression"] == ["day"]
    assert p1["forbid_findings"] == ["ragged_rows"]

    # Checking the same source against itself passes cleanly.
    result = baseline.check(baseline=baseline, **p1)
    assert result.verdict == "pass"


def test_starter_policy_skips_unique_and_key_nulls_on_small_tables(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "small.csv", rows=10)
    baseline = dp.profile_file(csv_path)
    policy = baseline.starter_policy()

    assert "unique_columns" not in policy
    assert "max_null_count_increase" not in policy
    assert "max_null_percentage_increase" not in policy
    assert policy["forbid_date_regression"] == ["day"]
    assert policy["max_row_count_drop"] == 5.0


def test_starter_policy_skips_all_null_columns_in_column_types(tmp_path: Path):
    csv_path = tmp_path / "null_col.csv"
    csv_path.write_text("id,empty_col\n1,\n2,\n3,\n", encoding="utf-8")
    baseline = dp.profile_file(csv_path)
    policy = baseline.starter_policy()

    assert policy["column_types"] == {"id": "integer"}


def test_starter_policy_omits_full_read_rules_on_partial_baseline(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "series.csv", rows=60)
    partial = dp.profile_file(csv_path, max_rows=20)
    policy = partial.starter_policy()

    assert policy["min_rows"] == 1
    assert policy["forbid_removed_columns"] is True
    assert "column_types" in policy
    assert "max_row_count_drop" not in policy
    assert "unique_columns" not in policy
    assert "max_null_count_increase" not in policy
    assert "max_null_percentage_increase" not in policy
    assert "forbid_date_regression" not in policy

    # Checking a full candidate against a partial baseline must still decide (not inconclusive).
    candidate = dp.profile_file(csv_path)
    result = candidate.check(baseline=partial, **policy)
    assert result.verdict == "pass"


def test_starter_policy_omits_ragged_rows_when_baseline_is_already_ragged(tmp_path: Path):
    csv_path = tmp_path / "ragged.csv"
    csv_path.write_text("a,b\n1,2\n3,4,5\n", encoding="utf-8")
    baseline = dp.profile_file(csv_path)
    policy = baseline.starter_policy()

    assert "forbid_findings" not in policy


def test_starter_policy_omits_ragged_rows_for_non_csv_baseline(tmp_path: Path):
    jsonl_path = tmp_path / "items.jsonl"
    jsonl_path.write_text('{"id": 1, "val": 10}\n{"id": 2, "val": 20}\n', encoding="utf-8")
    baseline = dp.profile_file(jsonl_path)
    policy = baseline.starter_policy()

    assert "forbid_findings" not in policy


def test_starter_policy_catches_regressions(tmp_path: Path):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    baseline = dp.profile_file(base_csv)
    policy = baseline.starter_policy()

    # Date regression: newest date moves back by 10 days.
    regressed_csv = _write_series_csv(tmp_path / "regressed.csv", rows=60, start=date(2025, 12, 20))
    res = dp.profile_file(regressed_csv).check(baseline=baseline, **policy)
    assert res.verdict == "fail"
    assert any(c.code == "forbid_date_regression" for c in res.violations)

    # Duplicate key: duplicate id=1.
    dup_lines = base_csv.read_text(encoding="utf-8").splitlines()
    dup_lines.append("1,2026-04-01,99.00,ok")
    dup_csv = tmp_path / "dup.csv"
    dup_csv.write_text("\n".join(dup_lines) + "\n", encoding="utf-8")
    res_dup = dp.profile_file(dup_csv).check(baseline=baseline, **policy)
    assert res_dup.verdict == "fail"
    assert any(c.code == "unique_column" and c.column == "id" for c in res_dup.violations)

    # Null introduced in unique key column.
    null_lines = base_csv.read_text(encoding="utf-8").splitlines()
    null_lines.append(",2026-04-01,99.00,ok")
    null_csv = tmp_path / "null_key.csv"
    null_csv.write_text("\n".join(null_lines) + "\n", encoding="utf-8")
    res_null = dp.profile_file(null_csv).check(baseline=baseline, **policy)
    assert res_null.verdict == "fail"
    assert any(
        c.code == "max_null_count_increase" and c.column == "id" for c in res_null.violations
    )


def _interval_rank_report(
    route: str, interval: Callable[[int], str], rank: Callable[[int], int | None]
) -> dp.ProfileReport:
    rows = [(i, interval(i), rank(i)) for i in range(60)]
    if route == "rows":
        return dp.profile([{"id": i, "interval": s, "rank": r} for i, s, r in rows])
    text = "".join(f"{i},{s},{'' if r is None else r}\n" for i, s, r in rows)
    report = dp.profile(("id,interval,rank\n" + text).encode(), format="csv")
    # A saved baseline is the usual input of the derivation.
    return dp.ProfileReport.from_json(report.to_json()) if route == "saved" else report


@pytest.mark.parametrize("route", ["csv", "saved", "rows"])
def test_starter_policy_does_not_take_distinct_text_as_a_key(route: str):
    """Text that is distinct by chance repeats on a healthy refresh (#1664)."""
    baseline = _interval_rank_report(route, lambda i: f"[{i}.1; {i}.9]", lambda i: i // 2)
    policy = baseline.starter_policy()
    assert policy["unique_columns"] == ["id"]

    refresh = _interval_rank_report("csv", lambda i: f"[{max(i, 1)}.1; 9]", lambda i: i // 2)
    assert refresh.check(baseline=baseline, **policy).verdict == "pass"


def test_starter_policy_takes_a_declared_text_identifier_as_a_key():
    """identifier_columns says the text is a key, so it keeps the key rules (#1664)."""
    data = ("code,n\n" + "".join(f"A-{i:03},{i // 2}\n" for i in range(60))).encode()
    baseline = dp.profile(data, format="csv", identifier_columns=["code"])
    policy = baseline.starter_policy()
    assert policy["unique_columns"] == ["code"]
    assert policy["max_null_count_increase"] == {"code": 0}

    repeated = dp.profile(data + b"A-000,1\n", format="csv", identifier_columns=["code"])
    result = repeated.check(baseline=baseline, **policy)
    assert [(c.code, c.column) for c in result.violations] == [("unique_column", "code")]


@pytest.mark.parametrize("route", ["csv", "saved", "rows"])
@pytest.mark.parametrize(
    ("empty_rows", "verdict"), [(0, "pass"), (3, "pass"), (4, "fail"), (24, "fail"), (60, "fail")]
)
def test_starter_policy_fails_an_always_filled_column_that_empties(
    route: str, empty_rows: int, verdict: str
):
    """3 of 60 rows is the 5-point allowance, 60 of 60 used to be inconclusive (#1664)."""
    baseline = _interval_rank_report(route, lambda i: "x", lambda i: i // 2)
    refresh = _interval_rank_report(
        "csv", lambda i: "x", lambda i: None if i < empty_rows else i // 2
    )
    result = refresh.check(baseline=baseline, **baseline.starter_policy())

    assert result.verdict == verdict
    failed = [(c.code, c.column) for c in result.violations]
    expected = [("max_null_percentage_increase", "rank")] if verdict == "fail" else []
    assert failed == expected


def test_starter_policy_gives_a_sparse_column_no_null_rule():
    """A column that already held nulls may hold more on a healthy refresh (#1664)."""
    baseline = _interval_rank_report("csv", lambda i: "x", lambda i: None if i < 6 else i // 2)
    policy = baseline.starter_policy()
    assert "rank" not in policy["max_null_percentage_increase"]

    refresh = _interval_rank_report("csv", lambda i: "x", lambda i: None if i < 30 else i // 2)
    assert refresh.check(baseline=baseline, **policy).verdict == "pass"


def test_cli_derives_starter_policy_by_default_with_baseline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    baseline_path = tmp_path / "baseline.json"
    dp.profile_file(base_csv).save(baseline_path)

    # Healthy refresh passes with no --policy and no rule flags.
    good_csv = _write_series_csv(tmp_path / "good.csv", rows=62)
    rc = entrypoint.main([str(good_csv), "--baseline", str(baseline_path), "--json"])
    captured = capsys.readouterr()
    assert rc == 0
    doc = json.loads(captured.out)
    assert doc["verdict"] == "pass"
    assert len(doc["checks"]) >= 5
    assert "policy: derived from baseline" in captured.err

    # Regressed refresh (row drop > 5%) fails automatically.
    bad_csv = _write_series_csv(tmp_path / "bad.csv", rows=40)
    rc_bad = entrypoint.main([str(bad_csv), "--baseline", str(baseline_path), "--json"])
    captured_bad = capsys.readouterr()
    assert rc_bad == 1
    doc_bad = json.loads(captured_bad.out)
    assert doc_bad["verdict"] == "fail"
    assert any(
        c["code"] == "max_row_count_drop" and c["status"] == "failed" for c in doc_bad["checks"]
    )


def test_cli_bootstrap_with_allow_missing_baseline_and_promote(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    day1 = _write_series_csv(tmp_path / "day1.csv", rows=60)
    baseline_path = tmp_path / "accepted.json"

    # Run 1: baseline absent -> bootstraps with min_rows=1 and promotes accepted.json.
    rc1 = entrypoint.main(
        [
            str(day1),
            "--baseline",
            str(baseline_path),
            "--allow-missing-baseline",
            "--promote",
            str(baseline_path),
        ]
    )
    cap1 = capsys.readouterr()
    assert rc1 == 0
    assert baseline_path.exists()
    assert "derived bootstrap" in cap1.err

    # Run 2: baseline exists -> derives full starter policy and catches a removed column.
    day2 = tmp_path / "day2.csv"
    day2.write_text("id,day,amount\n1,2026-01-01,10.50\n", encoding="utf-8")
    rc2 = entrypoint.main(
        [
            str(day2),
            "--baseline",
            str(baseline_path),
            "--allow-missing-baseline",
            "--promote",
            str(baseline_path),
        ]
    )
    cap2 = capsys.readouterr()
    assert rc2 == 1
    assert "forbid_removed_column" in cap2.err


def test_cli_write_policy_round_trips_identically(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    baseline_path = tmp_path / "baseline.json"
    dp.profile_file(base_csv).save(baseline_path)
    policy_path = tmp_path / "starter.json"

    rc = entrypoint.main(
        [
            str(base_csv),
            "--baseline",
            str(baseline_path),
            "--write-policy",
            str(policy_path),
            "--json",
        ]
    )
    cap = capsys.readouterr()
    assert rc == 0
    assert policy_path.exists()
    assert f"wrote {policy_path}" in cap.err

    # Re-running with --policy starter.json produces the same verdict and check codes.
    derived_doc = json.loads(cap.out)
    rc2 = entrypoint.main(
        [
            str(base_csv),
            "--baseline",
            str(baseline_path),
            "--policy",
            str(policy_path),
            "--json",
        ]
    )
    cap2 = capsys.readouterr()
    assert rc2 == 0
    reloaded_doc = json.loads(cap2.out)
    assert [c["code"] for c in reloaded_doc["checks"]] == [c["code"] for c in derived_doc["checks"]]


def test_cli_guardrails_do_not_derive_when_policy_or_rules_explicit(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    baseline_path = tmp_path / "baseline.json"
    dp.profile_file(base_csv).save(baseline_path)

    # Empty --policy file must still exit 3, never silently fall back to derived rules.
    empty_policy = tmp_path / "empty.json"
    empty_policy.write_text("{}", encoding="utf-8")
    rc = entrypoint.main(
        [str(base_csv), "--baseline", str(baseline_path), "--policy", str(empty_policy)]
    )
    capsys.readouterr()
    assert rc == 3

    # Explicit rule flag runs only that rule, not derived rules.
    shrunk = _write_series_csv(tmp_path / "shrunk.csv", rows=10)
    rc_explicit = entrypoint.main(
        [str(shrunk), "--baseline", str(baseline_path), "--min-rows", "1", "--json"]
    )
    cap_explicit = capsys.readouterr()
    assert rc_explicit == 0
    doc = json.loads(cap_explicit.out)
    assert [c["code"] for c in doc["checks"]] == ["min_rows"]

    # No --baseline and no rules still exits 3.
    rc_no_base = entrypoint.main([str(base_csv)])
    capsys.readouterr()
    assert rc_no_base == 3


def test_cli_write_policy_rejects_invalid_combinations(tmp_path: Path):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=10)
    baseline_path = tmp_path / "baseline.json"
    dp.profile_file(base_csv).save(baseline_path)
    out_policy = tmp_path / "out.json"

    with pytest.raises(SystemExit) as exc1:
        entrypoint.main([str(base_csv), "--write-policy", str(out_policy)])
    assert exc1.value.code == 3

    with pytest.raises(SystemExit) as exc2:
        entrypoint.main(
            [
                str(base_csv),
                "--baseline",
                str(baseline_path),
                "--min-rows",
                "1",
                "--write-policy",
                str(out_policy),
            ]
        )
    assert exc2.value.code == 3


def test_starter_policy_requires_explicit_exact_unique_flag(tmp_path: Path):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    summary = dp.profile_file(base_csv).to_dict()
    for col in summary["columns"]:
        col.pop("unique_count_is_approximate", None)
    loaded = dp.ProfileReport.from_dict(summary)

    policy = loaded.starter_policy()
    assert "unique_columns" not in policy
    assert "max_null_count_increase" not in policy


def test_starter_policy_requires_recorded_unsampled_zero_error_scan(tmp_path: Path):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    raw = dp.profile_file(base_csv).to_dict()

    no_sampling_flag = json.loads(json.dumps(raw))
    no_sampling_flag["execution"].pop("sampling_applied", None)
    p_unrecorded = dp.ProfileReport.from_dict(no_sampling_flag).starter_policy()
    assert "max_row_count_drop" not in p_unrecorded
    assert "unique_columns" not in p_unrecorded
    assert "forbid_date_regression" not in p_unrecorded

    with_errors = json.loads(json.dumps(raw))
    with_errors["execution"]["error_count"] = 2
    p_errors = dp.ProfileReport.from_dict(with_errors).starter_policy()
    assert "max_row_count_drop" not in p_errors
    assert "unique_columns" not in p_errors
    assert "forbid_date_regression" not in p_errors


def test_starter_policy_checks_date_statistics_coverage(tmp_path: Path):
    base_csv = _write_series_csv(tmp_path / "base.csv", rows=60)
    doc = json.loads(dp.profile_file(base_csv).to_json())
    doc["metric_semantics"].pop("date_statistics", None)
    doc["metric_semantics"].pop("value_facts", None)

    # Complete retained population (classified == non_null == 60) still
    # derives forbid_date_regression.
    complete_legacy = dp.ProfileReport.from_json(json.dumps(doc))
    assert complete_legacy.starter_policy()["forbid_date_regression"] == ["day"]

    # Sampled retained population (classified < non_null) omits forbid_date_regression.
    sampled_doc = json.loads(json.dumps(doc))
    for col in sampled_doc["column_profiles"]:
        if col["name"] == "day":
            col["type_homogeneity"] = {"numeric": 0, "date": 30, "boolean": 0, "text": 0}
    sampled_legacy = dp.ProfileReport.from_json(json.dumps(sampled_doc))
    assert "forbid_date_regression" not in sampled_legacy.starter_policy()


def test_starter_policy_skips_a_column_named_star(tmp_path: Path):
    csv_path = tmp_path / "star.csv"
    csv_path.write_text("*,b\n" + "".join(f"{i},{i}\n" for i in range(60)), encoding="utf-8")
    baseline = dp.profile_file(csv_path)
    policy = baseline.starter_policy()

    assert "*" not in policy["column_types"]
    assert "*" not in policy["unique_columns"]
    assert "*" not in policy["max_null_count_increase"]
    assert "*" not in policy.get("max_null_percentage_increase", {})
    assert baseline.check(baseline=baseline, **policy).verdict == "pass"


def test_starter_policy_requires_recorded_null_tokens(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "base.csv", rows=60)
    current = dp.profile_file(csv_path)
    doc = json.loads(current.to_json())
    doc["metric_semantics"].pop("null_tokens", None)
    legacy = dp.ProfileReport.from_json(json.dumps(doc))
    policy = legacy.starter_policy()

    assert policy["unique_columns"] == ["id", "day"]
    assert "max_null_count_increase" not in policy
    assert "max_null_percentage_increase" not in policy
    assert current.check(baseline=legacy, **policy).verdict == "pass"


def test_starter_policy_requires_recorded_date_forms(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "base.csv", rows=60)
    current = dp.profile_file(csv_path)
    doc = json.loads(current.to_json())
    doc["metric_semantics"].pop("date_forms", None)
    legacy = dp.ProfileReport.from_json(json.dumps(doc))
    policy = legacy.starter_policy()

    assert "forbid_date_regression" not in policy
    assert current.check(baseline=legacy, **policy).verdict == "pass"


def test_starter_policy_of_an_older_baseline_lets_declared_text_be_retyped(tmp_path: Path):
    """An unchanged source must pass, or the checkpoint never promotes (#1551)."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")

    codes = [str(1000 + i) for i in range(95)] + [f"A-{i}" for i in range(5)]
    source = tmp_path / "codes.parquet"
    table = pa.table(
        {
            "code": codes,
            "digits": [str(1000 + i) for i in range(100)],
            "ratio": [i + 0.5 for i in range(99)] + [float("nan")],
        }
    )
    pq.write_table(table, source)

    # A CSV of the same codes still has the type and counts 0.15 gave the text
    # column; the Parquet file supplies the declaration.
    csv_path = tmp_path / "codes.csv"
    csv_path.write_text("code\n" + "\n".join(codes) + "\n", encoding="utf-8")
    doc = json.loads(dp.profile_file(source).to_json())
    old_code = json.loads(dp.profile_file(csv_path).to_json())["column_profiles"][0]
    declared = doc["column_profiles"][0]
    assert (declared["name"], declared["data_type"]) == ("code", "String")
    old_code["native_type"] = declared["native_type"]
    doc["column_profiles"][0] = old_code
    current_definitions = json.loads(json.dumps(doc))
    doc["metric_semantics"].pop("declared_text_typing")

    legacy = dp.ProfileReport.from_json(json.dumps(doc))
    assert (legacy["code"].data_type, legacy["code"].invalid_count) == ("float", 5)
    assert legacy.starter_policy()["column_types"] == {"digits": "integer", "ratio": "float"}

    # The exception ends with the first baseline that records the definition.
    recorded = dp.ProfileReport.from_json(json.dumps(current_definitions))
    assert recorded.starter_policy()["column_types"]["code"] == "float"

    baseline = tmp_path / "accepted.json"
    baseline.write_text(json.dumps(doc), encoding="utf-8")
    args = [str(source), "--baseline", str(baseline), "--promote", str(baseline)]
    assert entrypoint.main(args) == 0
    promoted = dp.ProfileReport.from_json(baseline.read_text(encoding="utf-8"))
    assert promoted.starter_policy()["column_types"]["code"] == "string"
    assert entrypoint.main(args) == 0


def test_starter_policy_requires_full_read_and_recorded_zero_for_ragged_rows(tmp_path: Path):
    csv_path = _write_series_csv(tmp_path / "base.csv", rows=60)
    raw = dp.profile_file(csv_path).to_dict()
    assert dp.ProfileReport.from_dict(raw).starter_policy()["forbid_findings"] == ["ragged_rows"]

    sampled = json.loads(json.dumps(raw))
    sampled["execution"]["sampling_applied"] = True
    assert "forbid_findings" not in dp.ProfileReport.from_dict(sampled).starter_policy()

    unrecorded = json.loads(json.dumps(raw))
    unrecorded["execution"].pop("ragged_row_count", None)
    assert "forbid_findings" not in dp.ProfileReport.from_dict(unrecorded).starter_policy()


def test_cli_write_policy_without_a_baseline_says_it_wrote_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    day1 = _write_series_csv(tmp_path / "day1.csv", rows=60)
    policy_path = tmp_path / "policy.json"
    rc = entrypoint.main(
        [
            str(day1),
            "--baseline",
            str(tmp_path / "missing.json"),
            "--allow-missing-baseline",
            "--write-policy",
            str(policy_path),
        ]
    )
    assert rc == 0
    assert not policy_path.exists()
    assert f"did not write {policy_path}" in capsys.readouterr().err
