"""Invalid-value gate rule, value bounds over invalid values, and column_types diagnostics (#1514).

``tests/it/invalid_percentage_gate.rs`` is the Rust twin. Here we cover every
input route from ``_profile_routes.py`` that declares no type (CSV engines,
bytes, JSON, JSONL, dict, rows),
canonical and flat summary round-trips, ``check()`` validation, and
``python -m dataprof.check`` with flags and a policy file.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pytest
from _profile_routes import DECLARED_TEXT, NAME, Route, _routes
from dataprof.check import __main__ as entrypoint

REPO_ROOT = Path(__file__).resolve().parents[2]


def _check(result: dp.QualityGateResult, code: str, column: str) -> dp.QualityCheck:
    for check in result.checks:
        if check.code == code and check.column == column:
            return check
    raise AssertionError(f"no {code} check for {column!r} in {result.to_dict()}")


def _election_values(*, with_invalid: bool) -> list[str]:
    values = [str(i) for i in range(1, 1941)]
    if with_invalid:
        values.extend(["x"] * 60)
    return values


def _dot_thousands_values(*, with_invalid: bool) -> list[str]:
    values = ["27.977"] * 9
    if with_invalid:
        values.append("47.385.107")
    return values


def _undeclared_routes(tmp_path: Path) -> dict[str, Route]:
    """The routes that declare no type: on the others a value that is not a
    number makes the column text, with no invalid values to count (#1551).
    ``test_declared_text_types.py`` covers their checks."""
    return {name: run for name, run in _routes(tmp_path).items() if name not in DECLARED_TEXT}


def test_every_undeclared_route_matches_on_2000_row_invalid_fixture(tmp_path: Path) -> None:
    routes = _undeclared_routes(tmp_path)
    dirty_values = _election_values(with_invalid=True)
    clean_values = _election_values(with_invalid=False)

    wrong: list[str] = []
    for label, run in routes.items():
        dirty = run("votes-dirty", dirty_values)
        dirty_loaded = dp.ProfileReport.from_json(dirty.to_json())

        strict = dirty.check(max_invalid_percentage={NAME: 0})
        if strict.to_dict() != dirty_loaded.check(max_invalid_percentage={NAME: 0}).to_dict():
            wrong.append(f"{label}: strict live != reloaded")
        if strict.verdict != "fail":
            wrong.append(f"{label}: strict verdict={strict.verdict!r}, want 'fail'")
        chk = _check(strict, "max_invalid_percentage", NAME)
        if chk.status != "failed" or chk.observed != 3.0:
            wrong.append(f"{label}: strict check={chk}")

        if dirty.check(max_invalid_percentage={NAME: 2.99}).verdict != "fail":
            wrong.append(f"{label}: 2.99 threshold should fail")
        if dirty.check(max_invalid_percentage={NAME: 3.0}).verdict != "pass":
            wrong.append(f"{label}: 3.0 threshold should pass")

        col_type = dirty.check(column_types={NAME: "integer"})
        if col_type.to_dict() != dirty_loaded.check(column_types={NAME: "integer"}).to_dict():
            wrong.append(f"{label}: column_types live != reloaded")
        type_chk = _check(col_type, "column_type", NAME)
        if (
            col_type.verdict != "fail"
            or type_chk.status != "failed"
            or "60 non-null values did not parse as numbers" not in type_chk.message
        ):
            wrong.append(f"{label}: column_types check={type_chk}")

        # Flat summary carries invalid_count on every route.
        flat = dirty.to_dict()
        if flat["columns"][0].get("invalid_count") != 60:
            wrong.append(f"{label}: flat invalid_count={flat['columns'][0].get('invalid_count')}")

        clean = run("votes-clean", clean_values)
        clean_res = clean.check(
            max_invalid_percentage={NAME: 0},
            column_types={NAME: "integer"},
        )
        if clean_res.verdict != "pass":
            wrong.append(f"{label} (clean): verdict={clean_res.verdict!r}, want 'pass'")

    assert not wrong, "\n".join(wrong)


def test_every_undeclared_route_matches_on_dot_thousands_value_bounds(tmp_path: Path) -> None:
    routes = _undeclared_routes(tmp_path)
    dirty_values = _dot_thousands_values(with_invalid=True)
    clean_values = _dot_thousands_values(with_invalid=False)

    wrong: list[str] = []
    for label, run in routes.items():
        dirty = run("total-dirty", dirty_values)
        dirty_loaded = dp.ProfileReport.from_json(dirty.to_json())

        for scope in ("full_source", "observed"):
            res = dirty.check(max_value={NAME: 1_000_000}, min_value={NAME: 0}, scope=scope)
            reloaded = dirty_loaded.check(
                max_value={NAME: 1_000_000}, min_value={NAME: 0}, scope=scope
            )
            if res.to_dict() != reloaded.to_dict():
                wrong.append(f"{label} [{scope}]: live != reloaded")
            if res.verdict != "inconclusive":
                wrong.append(f"{label} [{scope}]: verdict={res.verdict!r}, want 'inconclusive'")
            for code in ("min_value", "max_value"):
                chk = _check(res, code, NAME)
                if (
                    chk.status != "not_evaluated"
                    or chk.reason != {"reason": "not_assessed"}
                    or chk.observed != 27.977
                    or "1 non-null value did not parse as a number and was excluded"
                    not in chk.message
                ):
                    wrong.append(f"{label} [{scope}] {code}: {chk}")

        # A failing bound over parsed values still fails.
        fail_res = dirty.check(max_value={NAME: 10})
        if fail_res.verdict != "fail":
            wrong.append(f"{label}: max_value=10 verdict={fail_res.verdict!r}, want 'fail'")

        clean = run("total-clean", clean_values)
        clean_res = clean.check(max_value={NAME: 1_000_000}, min_value={NAME: 0})
        if clean_res.verdict != "pass":
            wrong.append(f"{label} (clean): verdict={clean_res.verdict!r}, want 'pass'")

    assert not wrong, "\n".join(wrong)


def test_none_invalid_count_is_inconclusive_never_pass() -> None:
    report = dp.profile(
        {
            "num": [1, 2, 3],
            "dt": ["2025-01-01", "2025-01-02", "2025-01-03"],
            "text": ["alpha", "beta", "gamma"],
            "flag": [True, False, True],
            "empty": [None, None, None],
            "nested": [{"a": 1}, {"a": 2}, {"a": 3}],
        }
    )
    assert report.check(max_invalid_percentage={"num": 0, "dt": 0}).verdict == "pass"

    res = report.check(
        max_invalid_percentage={
            "text": 100,
            "flag": 100,
            "empty": 100,
            "nested": 100,
            "missing": 100,
        }
    )
    assert res.verdict == "inconclusive"
    assert _check(res, "max_invalid_percentage", "missing").reason == {
        "reason": "column_not_profiled"
    }
    for col in ("text", "flag", "empty", "nested"):
        chk = _check(res, "max_invalid_percentage", col)
        assert chk.status == "not_evaluated"
        assert chk.reason == {"reason": "not_assessed"}
        assert chk.observed is None

    # Statistics skipped -> invalid_count is None -> inconclusive, never pass.
    no_stats = dp.profile({"votes": [1, 2, 3]}, metrics=["schema"])
    assert no_stats["votes"].invalid_count is None
    skipped = no_stats.check(max_invalid_percentage={"votes": 100})
    assert skipped.verdict == "inconclusive"
    assert _check(skipped, "max_invalid_percentage", "votes").reason == {"reason": "not_assessed"}


def test_flat_summary_preserves_and_validates_invalid_count_and_works_as_baseline() -> None:
    report = dp.profile({"votes": _election_values(with_invalid=True), "label": ["a"] * 2000})
    flat = report.to_dict()
    cols = {col["name"]: col for col in flat["columns"]}
    assert cols["votes"]["invalid_count"] == 60
    assert "invalid_count" not in cols["label"]

    restored = dp.ProfileReport.from_dict(flat)
    assert restored["votes"].invalid_count == 60
    assert restored["label"].invalid_count is None
    assert restored.to_dict()["columns"][0]["invalid_count"] == 60

    # Flat summary works as a baseline for check().
    against = report.check(
        baseline=restored,
        max_invalid_percentage={"votes": 0},
        max_row_count_drop=5,
    )
    assert against.verdict == "fail"
    assert _check(against, "max_invalid_percentage", "votes").status == "failed"

    # Malformed invalid_count in a flat dict is rejected by from_dict().
    for bad in ("60", -1, True, 1.5):
        corrupt = json.loads(json.dumps(flat))
        corrupt["columns"][0]["invalid_count"] = bad
        with pytest.raises(ValueError, match="invalid_count"):
            dp.ProfileReport.from_dict(corrupt)


def test_policy_validation_errors() -> None:
    report = dp.profile({"votes": [1, 2, 3]})

    bad_args: tuple[Any, ...] = (
        {"*": 0},
        {"votes": -1},
        {"votes": 100.1},
        {"votes": float("nan")},
        {"votes": float("inf")},
        {"votes": True},
        {"votes": "0"},
        {1: 0},
        0,
        ["votes"],
    )
    for bad_arg in bad_args:
        with pytest.raises(ValueError):
            report.check(max_invalid_percentage=bad_arg)


def test_cli_flags_and_policy_file(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    dirty_csv = tmp_path / "votes_dirty.csv"
    dirty_csv.write_text("votes\n" + "\n".join(_election_values(with_invalid=True)) + "\n")
    clean_csv = tmp_path / "votes_clean.csv"
    clean_csv.write_text("votes\n" + "\n".join(_election_values(with_invalid=False)) + "\n")
    total_csv = tmp_path / "total.csv"
    total_csv.write_text("Total\n" + "\n".join(_dot_thousands_values(with_invalid=True)) + "\n")

    schema = json.loads(
        (REPO_ROOT / "docs/schema/gate-result.v1.schema.json").read_text(encoding="utf-8")
    )
    validator = jsonschema.Draft202012Validator(schema)

    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps({"max_invalid_percentage": {"votes": 0}, "column_types": {"votes": "integer"}}),
        encoding="utf-8",
    )

    # Policy file fails dirty CSV (exit 1) and emits schema-valid JSON.
    rc = entrypoint.main([str(dirty_csv), "--policy", str(policy_path), "--json"])
    assert rc == 1
    doc: dict[str, Any] = json.loads(capsys.readouterr().out)
    validator.validate(doc)
    assert doc["verdict"] == "fail"
    by_code = {c["code"]: c for c in doc["checks"]}
    assert by_code["max_invalid_percentage"]["status"] == "failed"
    assert by_code["max_invalid_percentage"]["observed"] == 3.0
    assert "60 non-null values did not parse as numbers" in by_code["column_type"]["message"]

    # Policy file passes clean CSV (exit 0).
    rc = entrypoint.main([str(clean_csv), "--policy", str(policy_path), "--json"])
    assert rc == 0
    clean_doc = json.loads(capsys.readouterr().out)
    validator.validate(clean_doc)
    assert clean_doc["verdict"] == "pass"

    # CLI flag overrides policy file.
    rc = entrypoint.main(
        [
            str(dirty_csv),
            "--policy",
            str(policy_path),
            "--max-invalid-percentage",
            "votes=5",
            "--column-type",
            "votes=float",
            "--json",
        ]
    )
    assert rc == 0
    capsys.readouterr()

    # Dot-thousands max_value exits 2 (inconclusive), not 0 (pass).
    rc = entrypoint.main([str(total_csv), "--max-value", "Total=1000000", "--json"])
    assert rc == 2
    total_doc = json.loads(capsys.readouterr().out)
    validator.validate(total_doc)
    assert total_doc["verdict"] == "inconclusive"
    assert "1 non-null value did not parse as a number" in total_doc["checks"][0]["message"]

    # Wildcard in policy file is a policy error (exit 3).
    bad_policy = tmp_path / "bad_policy.json"
    bad_policy.write_text(json.dumps({"max_invalid_percentage": {"*": 0}}), encoding="utf-8")
    rc = entrypoint.main([str(clean_csv), "--policy", str(bad_policy), "--json"])
    assert rc == 3
    err_doc = json.loads(capsys.readouterr().out)
    assert err_doc["error"]["kind"] == "policy"


def test_invalid_count_decides_on_the_exact_count_on_every_undeclared_route(
    tmp_path: Path,
) -> None:
    # One `x` in 30,001 values rounds to 0.00%: the zero percentage passes,
    # the zero count fails.
    dirty_values = [str(i) for i in range(1, 30_001)] + ["x"]
    clean_values = [str(i) for i in range(1, 30_001)]
    rules: dict[str, Any] = {
        "max_invalid_percentage": {NAME: 0},
        "max_invalid_count": {NAME: 0},
    }

    wrong: list[str] = []
    for label, run in _undeclared_routes(tmp_path).items():
        dirty = run("votes-one-x", dirty_values)
        for form, report in (
            ("live", dirty),
            ("reloaded", dp.ProfileReport.from_json(dirty.to_json())),
        ):
            res = report.check(**rules)
            pct = _check(res, "max_invalid_percentage", NAME)
            count = _check(res, "max_invalid_count", NAME)
            if (pct.status, count.status, count.observed) != ("passed", "failed", 1):
                wrong.append(
                    f"{label} {form}: percentage {pct.status}, count {count.status} "
                    f"observed {count.observed!r}"
                )
        clean = run("votes-clean", clean_values).check(**rules)
        if _check(clean, "max_invalid_count", NAME).status != "passed":
            wrong.append(f"{label} clean: {clean.to_dict()}")
    assert not wrong, wrong


def test_invalid_count_without_a_count_is_inconclusive() -> None:
    report = dp.profile({"label": ["a", "b", "c"]})
    res = report.check(max_invalid_count={"label": 100})
    assert res.verdict == "inconclusive"
    assert _check(res, "max_invalid_count", "label").reason == {"reason": "not_assessed"}

    no_stats = dp.profile({"votes": [1, 2, 3]}, metrics=["schema"])
    skipped = no_stats.check(max_invalid_count={"votes": 100})
    assert skipped.verdict == "inconclusive"
    assert _check(skipped, "max_invalid_count", "votes").observed is None


def test_invalid_count_policy_validation_errors() -> None:
    report = dp.profile({"votes": [1, 2, 3]})
    bad_args: tuple[Any, ...] = (
        {"*": 0},
        {"votes": -1},
        {"votes": 1.5},
        {"votes": True},
        {"votes": "0"},
        {1: 0},
        0,
        ["votes"],
    )
    for bad_arg in bad_args:
        with pytest.raises(ValueError, match="max_invalid_count"):
            report.check(max_invalid_count=bad_arg)


def test_invalid_count_cli_flag_and_policy_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    dirty_csv = tmp_path / "votes_dirty.csv"
    dirty_csv.write_text("votes\n" + "\n".join(_election_values(with_invalid=True)) + "\n")
    clean_csv = tmp_path / "votes_clean.csv"
    clean_csv.write_text("votes\n" + "\n".join(_election_values(with_invalid=False)) + "\n")
    schema = json.loads(
        (REPO_ROOT / "docs/schema/gate-result.v1.schema.json").read_text(encoding="utf-8")
    )
    validator = jsonschema.Draft202012Validator(schema)

    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps({"max_invalid_count": {"votes": 0}}), encoding="utf-8")
    assert entrypoint.main([str(dirty_csv), "--policy", str(policy_path), "--json"]) == 1
    doc = json.loads(capsys.readouterr().out)
    validator.validate(doc)
    check = next(c for c in doc["checks"] if c["code"] == "max_invalid_count")
    assert (check["status"], check["observed"]) == ("failed", 60)

    assert entrypoint.main([str(clean_csv), "--policy", str(policy_path), "--json"]) == 0
    capsys.readouterr()

    # The flag overrides the policy file.
    rc = entrypoint.main(
        [str(dirty_csv), "--policy", str(policy_path), "--max-invalid-count", "votes=60", "--json"]
    )
    assert rc == 0
    capsys.readouterr()

    bad_policy = tmp_path / "bad_policy.json"
    bad_policy.write_text(json.dumps({"max_invalid_count": {"*": 0}}), encoding="utf-8")
    assert entrypoint.main([str(clean_csv), "--policy", str(bad_policy), "--json"]) == 3
    assert json.loads(capsys.readouterr().out)["error"]["kind"] == "policy"
