"""The baseline gate's rule on a numeric column's mean, ``max_mean_change`` (#1703).

`tests/it/mean_change_gate.rs` is the Rust twin. Here the extra routes are the
Python ones: dicts, pandas, Arrow and Parquet inputs, CSV bytes, groups, and
the ``python -m dataprof.check`` flag and policy-file key.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint

pa = pytest.importorskip("pyarrow")
pd = pytest.importorskip("pandas")
pq = pytest.importorskip("pyarrow.parquet")


def _parquet(values: list[float | None]) -> dp.ProfileReport:
    buffer = io.BytesIO()
    pq.write_table(pa.table({"v": pa.array(values, pa.float64())}), buffer)
    return dp.profile(buffer.getvalue(), format="parquet")


def _csv(values: list[float | None]) -> dp.ProfileReport:
    rows = "".join(f"{i},{'' if value is None else value}\n" for i, value in enumerate(values))
    return dp.profile(f"i,v\n{rows}".encode(), format="csv")


ROUTES: dict[str, Callable[[list[float | None]], dp.ProfileReport]] = {
    "dict": lambda values: dp.profile({"v": values}),
    "pandas": lambda values: dp.profile(pd.DataFrame({"v": values})),
    "arrow": lambda values: dp.profile(pa.table({"v": pa.array(values, pa.float64())})),
    "decimal": lambda values: dp.profile(
        pa.table({"v": pa.array(values, pa.float64()).cast(pa.decimal128(20, 4))})
    ),
    "parquet": _parquet,
    "csv bytes": _csv,
}

BASELINE_FORMS: dict[str, Callable[[dp.ProfileReport], dp.ProfileReport]] = {
    "live": lambda report: report,
    "to_json": lambda report: dp.ProfileReport.from_json(report.to_json()),
    "to_dict": lambda report: dp.ProfileReport.from_dict(report.to_dict()),
}

CASES: list[tuple[str, list[float | None], list[float | None], float, str]] = [
    ("unchanged", [10.0, 30.0], [30.0, 10.0], 0, "passed"),
    ("fell", [800.0, 820.0], [330.0, 340.0], 10, "failed"),
    ("rose", [100.0, 100.0], [111.0, 111.0], 10, "failed"),
    ("at the limit", [0.1, 0.1], [0.09, 0.09], 10, "passed"),
    ("a null is not a zero", [10.0, 10.0], [10.0, None], 0, "passed"),
    ("zero held", [-1.0, 1.0], [-2.0, 2.0], 0, "passed"),
    ("zero moved", [-1.0, 1.0], [1.0, 2.0], 1000, "zero_baseline"),
]


def _status(result: dp.QualityGateResult) -> str:
    (check,) = [check for check in result.checks if check.code == "max_mean_change"]
    return check.status if check.reason is None else check.reason["reason"]


def test_every_route_and_baseline_form_reaches_the_same_status():
    wrong = []
    for route, build in ROUTES.items():
        for case, before, after, percent, expected in CASES:
            report, baseline = build(after), build(before)
            for form, read in BASELINE_FORMS.items():
                got = _status(report.check(baseline=read(baseline), max_mean_change={"v": percent}))
                if got != expected:
                    wrong.append(f"{route}/{form}/{case}: {got}, expected {expected}")
    assert not wrong, "\n".join(wrong)


def test_values_that_shrank_pass_every_other_rule_and_fail_this_one():
    before = dp.profile({"day": [1, 2, 3, 4], "occupied": [800, 820, 810, 830]})
    after = dp.profile({"day": [1, 2, 3, 4], "occupied": [330, 340, 335, 345]})
    others: dict[str, Any] = {
        **before.starter_policy(),
        "max_row_count_drop": 0,
        "max_null_count_increase": {"*": 0},
        "max_distinct_drop": {"*": 0},
    }
    assert after.check(baseline=before, **others).verdict == "pass"
    result = after.check(baseline=before, max_mean_change={"occupied": 10})
    (check,) = result.violations
    assert check.baseline is not None
    assert (check.observed, check.baseline["observed"], check.baseline["change"]) == (
        337.5,
        815.0,
        -58.59,
    )
    compared = before.compare(after)["columns"]["occupied"]["statistics"]["mean"]
    assert compared["rel_pct"] == check.baseline["change"]
    text = str(result)
    assert "a relative change of at most 10.0% either way" in text, text
    assert "max_mean_change" not in before.starter_policy()


@pytest.mark.parametrize("bad", [{"*": 10}, 10, {"v": -1}, {"v": "10"}, {"v": float("nan")}])
def test_a_wildcard_and_a_bad_limit_are_refused(bad: Any):
    report = dp.profile({"v": [1, 2]})
    with pytest.raises(ValueError, match="max_mean_change"):
        report.check(baseline=report, max_mean_change=bad)


def test_the_rule_needs_a_baseline():
    with pytest.raises(ValueError, match="max_mean_change"):
        dp.profile({"v": [1, 2]}).check(max_mean_change={"v": 10})


def test_skipped_statistics_are_not_assessed():
    full = dp.profile({"v": [1, 2]})
    bare = dp.profile({"v": [1, 2]}, metrics=["schema"])
    limit = {"v": 10}
    assert _status(bare.check(baseline=full, max_mean_change=limit)) == "not_assessed"
    assert _status(full.check(baseline=bare, max_mean_change=limit)) == "not_in_baseline"


def test_an_infinite_value_is_named_as_one_the_mean_left_out():
    finite = dp.profile(pa.table({"v": [1.0, 2.0, 3.0]}))
    infinite = dp.profile(pa.table({"v": [1.0, float("inf"), 3.0]}))
    result = infinite.check(baseline=finite, max_mean_change={"v": 10})
    assert _status(result) == "not_assessed"
    assert result.checks[0].message == (
        "1 non-null value of this column is not a finite number in this report, so its mean "
        "leaves that value out"
    )


def test_a_group_is_judged_on_its_own_mean():
    """West halves while east grows, so the table's mean holds."""
    header = "area,v\n"
    before = header + "west,100\nwest,100\neast,100\neast,100\n"
    after = header + "west,50\nwest,50\neast,150\neast,150\n"
    old, new = (
        dp.profile(text.encode(), format="csv", group_by="area") for text in (before, after)
    )
    assert new.check(baseline=old, max_mean_change={"v": 10}).verdict == "pass"
    groups = {
        "max_mean_change": {"v": 10},
        "overrides": [{"group": "east", "max_mean_change": {"v": 60}}],
    }
    result = new.check(baseline=old, groups=groups)
    assert [(check.group, check.code) for check in result.violations] == [
        (("west",), "max_mean_change")
    ]
    assert {check.group: check.status for check in result.checks}[("east",)] == "passed"


@pytest.mark.parametrize("route", ["flag", "policy file"])
def test_the_command_line_takes_the_rule(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], route: str
):
    source, baseline = tmp_path / "daily.csv", tmp_path / "baseline.json"
    source.write_text("a=b,w\n100,1\n100,1\n", encoding="utf-8")
    dp.profile(source).save(baseline)
    source.write_text("a=b,w\n50,1\n50,1\n", encoding="utf-8")
    if route == "flag":
        rule = ["--max-mean-change", "a=b=10", "--max-mean-change", "w=0"]
    else:
        policy = tmp_path / "policy.json"
        policy.write_text(json.dumps({"max_mean_change": {"a=b": 10, "w": 0}}), encoding="utf-8")
        rule = ["--policy", str(policy)]
    assert entrypoint.main([str(source), "--baseline", str(baseline), "--json", *rule]) == 1
    document = json.loads(capsys.readouterr().out)
    checks = {check["column"]: check["status"] for check in document["checks"]}
    assert checks == {"a=b": "failed", "w": "passed"}
