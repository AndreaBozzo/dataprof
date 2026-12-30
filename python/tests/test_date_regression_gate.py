"""Baseline date-regression gate, ``forbid_date_regression`` (#1523).

``tests/it/date_regression_gate.rs`` is the Rust twin. Here we cover Rust/Python
JSON parity of the serialized checks, Python in-memory routes, the ``check()``
keyword validation, the CLI flag and policy key, flag-over-policy precedence,
multi-source refusal, and a rolling ``--promote`` loop where a rollback fails
and is not promoted.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pytest
from dataprof._dataprof import QualityPolicy
from dataprof.check import __main__ as entrypoint

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")

REPO_ROOT = Path(__file__).resolve().parents[2]
BASE_DATES = ["2025-12-15", "2025-12-16", "2025-12-17"]


def _csv(dates: list[str], *, column: str = "published_at") -> bytes:
    return (f"{column},x\n" + "".join(f"{d},{i}\n" for i, d in enumerate(dates))).encode()


def _days(dates: list[str]) -> list[dt.date]:
    return [dt.date.fromisoformat(d) for d in dates]


ROUTES: dict[str, Callable[[list[str]], dp.ProfileReport]] = {
    "dict of strings": lambda dates: dp.profile(
        {"published_at": dates, "x": list(range(len(dates)))}
    ),
    "dict of dates": lambda dates: dp.profile(
        {"published_at": _days(dates), "x": list(range(len(dates)))}
    ),
    "pandas datetime64": lambda dates: dp.profile(
        pd.DataFrame({"published_at": pd.to_datetime(dates), "x": range(len(dates))})
    ),
    "arrow date32": lambda dates: dp.profile(
        pa.table({"published_at": pa.array(_days(dates)), "x": list(range(len(dates)))})
    ),
    "arrow timestamp utc": lambda dates: dp.profile(
        pa.table(
            {
                "published_at": pa.array(
                    [dt.datetime.fromisoformat(d + "T23:30:00") for d in dates],
                    pa.timestamp("us", tz="UTC"),
                ),
                "x": list(range(len(dates))),
            }
        )
    ),
    "csv bytes": lambda dates: dp.profile(_csv(dates), format="csv"),
    "to_json": lambda dates: dp.ProfileReport.from_json(
        dp.profile(_csv(dates), format="csv").to_json()
    ),
}


def _check(result: dp.QualityGateResult) -> dp.QualityCheck:
    (check,) = [check for check in result.checks if check.code == "forbid_date_regression"]
    return check


def _status(check: dp.QualityCheck) -> str:
    return check.status if check.reason is None else check.reason["reason"]


@pytest.fixture(scope="module")
def schema_validator() -> Any:
    path = REPO_ROOT / "docs/schema/gate-result.v1.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


def test_every_python_route_decides_date_regression_alike() -> None:
    cases: list[tuple[str, list[str], str, str, str, int]] = [
        ("later", ["2025-12-15", "2025-12-22"], "pass", "passed", "2025-12-22", 5),
        ("equal", ["2025-12-10", "2025-12-17"], "pass", "passed", "2025-12-17", 0),
        ("earlier", ["2025-12-01", "2025-12-10"], "fail", "failed", "2025-12-10", -7),
    ]
    wrong: list[str] = []
    for label, current_dates, verdict, status, obs, delta in cases:
        for route, make_report in ROUTES.items():
            base = make_report(BASE_DATES)
            curr = make_report(current_dates)
            result = curr.check(baseline=base, forbid_date_regression=["published_at"])
            check = _check(result)
            got = (
                result.verdict,
                _status(check),
                check.observed,
                None if check.baseline is None else check.baseline["observed"],
                None if check.baseline is None else check.baseline["change"],
            )
            want = (verdict, status, obs, "2025-12-17", delta)
            if got != want:
                wrong.append(f"{label} [{route}]: got {got!r}, want {want!r}")
    assert not wrong, "\n".join(wrong)


def test_rust_and_python_serialized_checks_match_across_every_status(
    schema_validator: Any,
) -> None:
    base = dp.profile(_csv(["2026-06-01", "2026-06-10"]), format="csv")
    later = dp.profile(_csv(["2026-06-01", "2026-06-12"]), format="csv")
    earlier = dp.profile(_csv(["2026-06-01", "2026-06-05"]), format="csv")
    ym_text = dp.profile(_csv(["2026-5", "2026-6"]), format="csv")
    capped = dp.profile(_csv(["2026-06-12", "2026-06-01"]), format="csv", max_rows=1)
    flat_base = dp.ProfileReport.from_dict(base.to_dict())
    legacy_flat_doc = base.to_dict()
    for column in legacy_flat_doc["columns"]:
        column.pop("stats", None)
    legacy_flat_base = dp.ProfileReport.from_dict(legacy_flat_doc)

    scenarios: list[tuple[str, dp.ProfileReport, dict[str, Any], str, str]] = [
        (
            "passed",
            later,
            {"baseline": base, "forbid_date_regression": ["published_at"]},
            "pass",
            "passed",
        ),
        (
            "failed",
            earlier,
            {"baseline": base, "forbid_date_regression": ["published_at"]},
            "fail",
            "failed",
        ),
        (
            "not_applicable",
            later,
            {"allow_missing_baseline": True, "forbid_date_regression": ["published_at"]},
            "pass",
            "not_applicable",
        ),
        (
            "not_assessed",
            ym_text,
            {"baseline": base, "forbid_date_regression": ["published_at"]},
            "inconclusive",
            "not_assessed",
        ),
        (
            "not_in_baseline (migration)",
            later,
            {"baseline": ym_text, "forbid_date_regression": ["published_at"]},
            "inconclusive",
            "not_in_baseline",
        ),
        (
            "passed (flat summary)",
            later,
            {"baseline": flat_base, "forbid_date_regression": ["published_at"]},
            "pass",
            "passed",
        ),
        (
            "failed (flat summary)",
            earlier,
            {"baseline": flat_base, "forbid_date_regression": ["published_at"]},
            "fail",
            "failed",
        ),
        (
            "not_in_baseline (legacy flat summary)",
            later,
            {"baseline": legacy_flat_base, "forbid_date_regression": ["published_at"]},
            "inconclusive",
            "not_in_baseline",
        ),
        (
            "evidence_incomplete",
            capped,
            {"baseline": base, "forbid_date_regression": ["published_at"]},
            "inconclusive",
            "evidence_incomplete",
        ),
    ]

    wrong: list[str] = []
    for name, report, kwargs, expected_verdict, expected_status in scenarios:
        result = report.check(**kwargs)
        py_doc = result.to_dict()
        baseline_obj = kwargs.get("baseline")
        rust_raw = report._native_report.quality_gate_json(
            QualityPolicy(
                {
                    "allow_missing_baseline": kwargs.get("allow_missing_baseline", False),
                    "forbid_date_regression": list(kwargs["forbid_date_regression"]),
                }
            ),
            baseline=None if baseline_obj is None else baseline_obj._delta_input(),
        )
        rust_doc = json.loads(rust_raw)

        if py_doc != rust_doc:
            wrong.append(f"{name}: Python != Rust:\n  py={py_doc}\n  rs={rust_doc}")
        if json.loads(result.to_json()) != py_doc:
            wrong.append(f"{name}: to_json() != to_dict()")
        if result.verdict != expected_verdict or _status(_check(result)) != expected_status:
            wrong.append(
                f"{name}: got ({result.verdict}, {_status(_check(result))}), "
                f"want ({expected_verdict}, {expected_status})"
            )
        schema_errors = [
            f"{e.json_path}: {e.message}" for e in schema_validator.iter_errors(py_doc)
        ]
        if schema_errors:
            wrong.append(f"{name}: schema errors: {schema_errors}")

    assert not wrong, "\n".join(wrong)


def test_check_api_validates_forbid_date_regression_and_requires_baseline() -> None:
    report = dp.profile(_csv(BASE_DATES), format="csv")
    with pytest.raises(ValueError, match="needs a baseline"):
        report.check(forbid_date_regression=["published_at"])

    invalid_values: list[Any] = [
        "published_at",
        b"published_at",
        123,
        {"published_at": 0},
        ["published_at", 42],
    ]
    wrong: list[str] = []
    for bad in invalid_values:
        try:
            report.check(baseline=report, forbid_date_regression=bad)
        except ValueError:
            continue
        wrong.append(f"accepted invalid value {bad!r}")
    assert not wrong, "\n".join(wrong)


@pytest.mark.parametrize("mode", ["flag", "policy-file"])
def test_cli_flag_and_policy_key_decide_regression(tmp_path: Path, mode: str) -> None:
    baseline = tmp_path / "baseline.json"
    dp.profile(_csv(["2026-06-01", "2026-06-10"]), format="csv").save(baseline)
    source = tmp_path / "today.csv"
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"forbid_date_regression": ["published_at"]}), encoding="utf-8")

    option = (
        ["--policy", str(policy)]
        if mode == "policy-file"
        else ["--forbid-date-regression", "published_at"]
    )
    base_args = [str(source), "--baseline", str(baseline), *option]

    source.write_bytes(_csv(["2026-06-01", "2026-06-08"]))
    assert entrypoint.main(base_args) == 1

    source.write_bytes(_csv(["2026-06-01", "2026-06-10"]))
    assert entrypoint.main(base_args) == 0

    source.write_bytes(_csv(["2026-06-01", "2026-06-12"]))
    assert entrypoint.main(base_args) == 0


def test_cli_repeatable_flag_and_flag_overrides_policy(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline = tmp_path / "baseline.json"
    dp.profile(
        b"a,b\n2026-06-01,2026-06-10\n2026-06-05,2026-06-20\n",
        format="csv",
    ).save(baseline)
    source = tmp_path / "today.csv"
    # `a` advances (06-05 -> 06-06), `b` regresses (06-20 -> 06-15).
    source.write_bytes(b"a,b\n2026-06-01,2026-06-10\n2026-06-06,2026-06-15\n")

    # Repeatable flag checks both `a` and `b` -> fails on `b`.
    code = entrypoint.main(
        [
            str(source),
            "--baseline",
            str(baseline),
            "--forbid-date-regression",
            "a",
            "--forbid-date-regression",
            "b",
            "--json",
        ]
    )
    assert code == 1
    doc = json.loads(capsys.readouterr().out)
    by_col = {check["column"]: check["status"] for check in doc["checks"]}
    assert by_col == {"a": "passed", "b": "failed"}

    # Policy names `b` (would fail), flag overrides to `a` (passes).
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"forbid_date_regression": ["b"]}), encoding="utf-8")
    code = entrypoint.main(
        [
            str(source),
            "--baseline",
            str(baseline),
            "--policy",
            str(policy),
            "--forbid-date-regression",
            "a",
            "--json",
        ]
    )
    assert code == 0
    doc = json.loads(capsys.readouterr().out)
    assert [(c["column"], c["status"]) for c in doc["checks"]] == [("a", "passed")]


def test_cli_refuses_multi_source_and_invalid_policy_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = tmp_path / "a.csv"
    b = tmp_path / "b.csv"
    a.write_bytes(_csv(["2026-06-01", "2026-06-10"]))
    b.write_bytes(_csv(["2026-06-01", "2026-06-11"]))

    # Multi-source refusal with CLI flag (exit 3).
    assert entrypoint.main([str(a), str(b), "--forbid-date-regression", "published_at"]) == 3
    err = capsys.readouterr().err
    assert "pass --baseline DIR, a directory with one report per source" in err

    # Multi-source refusal with policy file (exit 3).
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"forbid_date_regression": ["published_at"]}), encoding="utf-8")
    assert entrypoint.main([str(a), str(b), "--policy", str(policy)]) == 3
    err = capsys.readouterr().err
    assert "pass --baseline DIR, a directory with one report per source" in err

    # Invalid policy JSON values refused (exit 3).
    baseline = tmp_path / "baseline.json"
    dp.profile(_csv(["2026-06-01", "2026-06-10"]), format="csv").save(baseline)
    wrong: list[str] = []
    for bad in ("published_at", 123, {"published_at": 0}, ["published_at", 7]):
        policy.write_text(json.dumps({"forbid_date_regression": bad}), encoding="utf-8")
        exit_code = entrypoint.main([str(a), "--baseline", str(baseline), "--policy", str(policy)])
        capsys.readouterr()
        if exit_code != 3:
            wrong.append(f"invalid value {bad!r} returned exit {exit_code}, want 3")
    assert not wrong, "\n".join(wrong)


def test_cli_promote_loop_rejects_rollback_without_promoting(tmp_path: Path) -> None:
    """Rolling ``--promote`` loop paired with a lag-aware ``max_date_age``:
    a rollback inside the age window fails and leaves the promoted baseline
    untouched."""
    source = tmp_path / "feed.csv"
    baseline = tmp_path / "baseline.json"
    policy = tmp_path / "policy.json"
    # Normal lag + cadence ceiling is 20 days; rollback happens inside that window.
    policy.write_text(
        json.dumps(
            {
                "max_date_age": {"published_at": 20},
                "forbid_date_regression": ["published_at"],
                "allow_missing_baseline": True,
                "promote": str(baseline),
            }
        ),
        encoding="utf-8",
    )

    def run(dates: list[str], ref_date: str) -> int:
        source.write_bytes(_csv(dates))
        return entrypoint.main(
            [
                str(source),
                "--baseline",
                str(baseline),
                "--policy",
                str(policy),
                "--reference-date",
                ref_date,
            ]
        )

    def baseline_max_date() -> str:
        doc = json.loads(baseline.read_text(encoding="utf-8"))
        return doc["column_profiles"][0]["stats"]["DateTime"]["max_datetime"]

    # Day 1 (first run): passes and creates initial baseline at 2026-06-10.
    assert run(["2026-06-01", "2026-06-10"], "2026-06-15") == 0
    assert baseline_max_date() == "2026-06-10"

    # Day 2 (advances): passes and promotes baseline to 2026-06-15.
    assert run(["2026-06-01", "2026-06-15"], "2026-06-20") == 0
    assert baseline_max_date() == "2026-06-15"

    # Day 3 (unchanged within lag window): passes and keeps baseline at 2026-06-15.
    assert run(["2026-06-01", "2026-06-15"], "2026-06-21") == 0
    assert baseline_max_date() == "2026-06-15"

    # Day 4 (rollback to 2026-06-12: age is 10d <= 20d, so max_date_age alone
    # would pass, but forbid_date_regression catches it and blocks promotion!).
    assert run(["2026-06-01", "2026-06-12"], "2026-06-22") == 1
    assert baseline_max_date() == "2026-06-15"

    # Day 5 (recovery to 2026-06-18): passes and promotes baseline to 2026-06-18.
    assert run(["2026-06-01", "2026-06-18"], "2026-06-23") == 0
    assert baseline_max_date() == "2026-06-18"
