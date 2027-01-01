"""Rules per group (`check(groups=)`), the CLI flags and `compare()` groups (#1154).

`tests/it/group_rules.rs` holds the evidence table; these cover what the Python
layer adds: the keyword, the result fields, the command line and the outputs.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pandas as pd
import pyarrow as pa
import pytest
from dataprof.check import __main__ as entrypoint

SCHEMA = Path(__file__).resolve().parents[2] / "docs/schema/gate-result.v1.schema.json"
CSV = "region,date,amount\nDE,2026-06-19,1\nDE,2026-06-20,2\nIT,2026-06-04,3\nIT,2026-06-05,\n"


def _grouped(text: str = CSV, **options: Any) -> dp.ProfileReport:
    options.setdefault("group_by", "region")
    return dp.profile(text.encode(), format="csv", reference_date="2026-06-20", **options)


def _outcomes(result: dp.QualityGateResult) -> list[tuple[Any, ...]]:
    return [(check.code, check.column, check.group, check.status) for check in result]


def test_one_row_fails_a_zero_change_allowance_per_group() -> None:
    def report(rows: int) -> dp.ProfileReport:
        return _grouped("region,amount\n" + "DE,1\n" * rows + "IT,2\n")

    before = report(20_001)
    wrong = []
    for rows, expected in ((20_000, ("failed", "passed")), (20_002, ("passed", "failed"))):
        result = report(rows).check(
            baseline=before,
            groups={"max_row_count_drop": 0, "max_row_count_growth": 0},
        )
        got = tuple(check.status for check in result if check.group == ("DE",))
        if got != expected:
            wrong.append(f"{rows}: {got}, expected {expected}")
    assert not wrong, "\n".join(wrong)


def test_a_stopped_group_fails_while_the_table_passes() -> None:
    report = _grouped()
    assert report.check(max_date_age={"date": 3}).verdict == "pass"
    result = report.check(groups={"max_date_age": {"date": 3}, "require": ["DE", "FR", None]})
    assert result.verdict == "fail"
    assert _outcomes(result) == [
        ("groups_listed", None, None, "passed"),
        ("require_group", None, ("DE",), "passed"),
        ("require_group", None, ("FR",), "failed"),
        ("require_group", None, (None,), "failed"),
        ("max_date_age", "date", ("DE",), "passed"),
        ("max_date_age", "date", ("IT",), "failed"),
    ]
    text = str(result)
    assert 'failed: max_date_age [date, group "IT"]' in text
    assert "failed: require_group [group null]" in text


def test_the_result_document_is_the_one_rust_writes() -> None:
    report = _grouped()
    baseline = _grouped("region,amount\nDE,1\nFR,2\n")
    result = report.check(
        baseline=baseline,
        groups={"require": ["DE"], "forbid_removed": True, "max_row_count_drop": 5},
    )
    document = result.to_dict()
    native = json.loads(
        report._native_report.quality_gate_json(  # type: ignore[union-attr]
            dp._gate._Policy(
                groups={"require": ["DE"], "forbid_removed": True, "max_row_count_drop": 5},
                baseline=baseline._delta_input(),
            )._native,  # ty: ignore[missing-attribute]
            baseline._delta_input(),
        )
    )
    for ours, rust in zip(document["checks"], native["checks"], strict=True):
        assert list(ours.items()) == list(rust.items())
    jsonschema.Draft202012Validator(json.loads(SCHEMA.read_text(encoding="utf-8"))).validate(
        document
    )
    # A check about the table carries no group.
    assert "group" not in report.check(min_rows=1).to_json()


def test_every_input_gives_the_same_checks(tmp_path: Path) -> None:
    rows = [
        {"region": "DE", "code": 1, "amount": 1.5},
        {"region": "DE", "code": 2, "amount": None},
        {"region": "IT", "code": 1, "amount": 9.5},
        {"region": None, "code": 3, "amount": 2.5},
    ]
    csv = tmp_path / "rows.csv"
    csv.write_text("region,code,amount\nDE,1,1.5\nDE,2,\nIT,1,9.5\n,3,2.5\n", encoding="utf-8")
    jsonl = tmp_path / "rows.jsonl"
    jsonl.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    groups = {
        "max_null_count": {"amount": 0},
        "max_value": {"amount": 5},
        "unique_columns": ["code"],
        "require": ["IT", None, "FR"],
    }
    results = {
        name: dp.profile(source, group_by="region").check(groups=groups).to_dict()["checks"]
        for name, source in {
            "csv": csv,
            "jsonl": jsonl,
            "rows": rows,
            "arrow": pa.Table.from_pylist(rows),
        }.items()
    }
    assert len(results["csv"]) == 13
    wrong = [name for name, checks in results.items() if checks != results["csv"]]
    assert wrong == []


def test_group_rules_ask_for_what_they_need() -> None:
    report = _grouped()
    with pytest.raises(ValueError, match="forbid_removed in groups"):
        report.check(groups={"forbid_removed": True})
    first_run = report.check(groups={"forbid_removed": True}, allow_missing_baseline=True)
    assert first_run.verdict == "pass"
    for groups, message in (
        ({"min_quality_score": 90}, "groups does not take min_quality_score"),
        ({"min_row": 1}, "groups has no rule min_row"),
        ({"min_rows": -1}, "groups: min_rows must be"),
    ):
        with pytest.raises(ValueError, match=message):
            report.check(groups=groups)
    with pytest.raises(ValueError, match="no requirement"):
        report.check(groups={})
    ungrouped = dp.profile(CSV.encode(), format="csv").check(groups={"min_rows": 1})
    assert ungrouped.verdict == "inconclusive"
    assert ungrouped.unevaluated[0].reason == {
        "reason": "groups_unavailable",
        "state": "not_requested",
    }


def test_withheld_keys_stay_out_of_the_result() -> None:
    text = "email,amount\nleaky-a@example.com,1\nleaky-b@example.com,2\n"
    report = _grouped(text, group_by="email")
    result = report.check(
        baseline=report, groups={"min_rows": 5, "forbid_removed": True, "require": ["x"]}
    )
    assert result.verdict == "inconclusive"
    assert "leaky" not in result.to_json() + str(result) + json.dumps(report.compare(report))

    # A sensitive column inside the groups of another one.
    text = "region,email\nDE,leaky-a@example.com\nDE,leaky-b@example.com\n"
    report = _grouped(text, value_counts=["email"])
    result = report.check(groups={"allowed_values": {"email": ["x"]}})
    assert "leaky" not in result.to_json() + str(result) + json.dumps(report.compare(report))


def test_compare_pairs_groups_from_live_and_saved_reports(tmp_path: Path) -> None:
    before, after = (
        _grouped("region,amount\nA,1\nA,2\nB,3\n"),
        _grouped("region,amount\nA,9\nC,3\n"),
    )
    delta = before.compare(after)["groups"]
    assert (delta["added"], delta["removed"]) == ([["C"]], [["B"]])
    assert delta["common"][0]["rows"] == {"a": 2, "b": 1}
    assert delta["common"][0]["columns"]["amount"]["statistics"]["max"]["delta"] == 7
    saved = tmp_path / "before.json"
    before.save(saved)
    assert dp.ProfileReport.load(saved).compare(after)["groups"] == delta
    assert dp.ProfileReport.from_dict(before.to_dict()).compare(after)["groups"] == delta
    partial = _grouped("region,amount\nA,1\nA,2\nB,3\n", max_rows=2)
    assert before.compare(partial)["groups"]["not_observed"] == {"a": [], "b": [["B"]]}
    plain = dp.profile(b"region,amount\nA,1\n", format="csv")
    assert "groups" not in plain.compare(plain)


def _cli(capsys: pytest.CaptureFixture[str], *argv: object) -> tuple[int, dict[str, Any], str]:
    code = entrypoint.main([str(arg) for arg in (*argv, "--json")])
    out, err = capsys.readouterr()
    return code, json.loads(out), err


def test_the_command_line_groups_by_a_column(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "daily.csv"
    source.write_text(CSV, encoding="utf-8")
    policy = tmp_path / "policy.json"
    policy.write_text(
        json.dumps({"groups": {"max_date_age": {"date": 3}, "forbid_removed": True}}),
        encoding="utf-8",
    )
    baseline = tmp_path / "baseline.json"
    _grouped(CSV + "FR,2026-06-20,1\n").save(baseline)
    flags = ("--policy", policy, "--reference-date", "2026-06-20")

    code, document, err = _cli(
        capsys, source, *flags, "--baseline", baseline, "--group-by", "region"
    )
    assert code == 1
    failed = [(c["code"], c["group"]) for c in document["checks"] if c["status"] == "failed"]
    assert failed == [("forbid_removed_group", ["FR"]), ("max_date_age", ["IT"])]
    assert 'max_date_age [date, group "IT"]' in err

    # Too many groups decide nothing, and the message says what to raise.
    code, document, err = _cli(
        capsys, source, *flags, "--baseline", baseline, "--group-by", "region", "--group-limit", 1
    )
    assert code == 2
    assert "group_limit" in err

    code, document, _ = _cli(capsys, source, *flags, "--baseline", baseline)
    assert code == 3
    assert document["error"]["kind"] == "policy"
    assert "pass --group-by COLUMN" in document["error"]["message"]


def test_the_command_line_groups_each_of_several_sources(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    for name, text in (("a.csv", CSV), ("b.csv", CSV.replace("IT,2026-06-04,3\n", ""))):
        (tmp_path / name).write_text(text, encoding="utf-8")
    policy = tmp_path / "policy.json"
    policy.write_text('{"groups": {"min_rows": 2}}', encoding="utf-8")
    code, document, _ = _cli(
        capsys, tmp_path / "a.csv", tmp_path / "b.csv", "--policy", policy, "--group-by", "region"
    )
    assert code == 1
    assert [entry["result"]["verdict"] for entry in document["sources"]] == ["pass", "fail"]


@pytest.mark.parametrize(
    "flags", [("--group-limit", "5"), ("--group-by", "region", "--group-limit", "1025")]
)
def test_the_command_line_refuses_a_group_limit(
    flags: tuple[str, ...], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "daily.csv"
    source.write_text(CSV, encoding="utf-8")
    with pytest.raises(SystemExit) as exit_info:
        entrypoint.main([str(source), "--min-rows", "1", *flags])
    assert exit_info.value.code == 3
    assert "group" in capsys.readouterr().err


def test_table_withholding_reaches_mixed_groups() -> None:
    marker = "leak@example.com"
    text = "region,x\n" + "A,a@example.com\n" * 30 + f"B,{marker}\nB,x\nB,y\nB,z\nB,q\n"
    for metrics in (None, ["schema"]):
        report = _grouped(text, value_counts=["x"], metrics=metrics)
        assert report["x"].value_counts == {"state": "withheld", "limit": 64, "reason": "Email"}
        result = report.check(groups={"allowed_values": {"x": ["x"]}})
        assert marker not in report.to_json() + result.to_json()
        assert result.verdict == "inconclusive"
        loaded = dp.ProfileReport.from_dict(report.to_dict())
        assert loaded.groups is not None
        for group in loaded.groups["items"]:
            assert group["column_profiles"][1]["value_counts"] == report["x"].value_counts


def test_table_withholding_reaches_repeated_keys() -> None:
    # Emails dominate distinct values but only one of the five repeated keys.
    marker = "leak@example.com"
    values = [marker, "a", "b", "c", "d"] * 100 + [f"x{i}@example.com" for i in range(24)]
    cases: tuple[dict[str, Any], ...] = ({"value_counts": ["x"]}, {"group_by": "x"})
    for options in cases:
        report = dp.profile({"x": values}, unique_keys=[["x"]], **options)
        assert report.composite_keys is not None
        key = report.composite_keys[0]
        assert key["repeated_rows"] == 495
        assert key["sample_repeated_keys"] == []
        assert key["samples_withheld"] == {"column": "x", "reason": "Email"}
        result = report.check(unique_columns=[["x"]])
        assert result.verdict == "fail"
        assert marker not in report.to_json() + result.to_json()


def test_overrides_and_exclude_in_python_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Issue #1698 example, key spellings, baseline-from-override, and CLI text + JSON."""
    csv_text = (
        "region,date,seen,amount\n"
        "north,2026-12-20,2026-12-20,10\n"
        "south,2026-12-19,2026-12-19,20\n"
        "west,2026-12-04,2026-12-19,30\n"
        "2019,2019-01-01,2019-01-01,\n"
        ",2018-01-01,2018-01-01,\n"
    )
    report = dp.profile(
        csv_text.encode(), format="csv", group_by="region", reference_date="2026-12-20"
    )
    wrong: list[str] = []

    # Shared limit fails west/2019/null; override + exclude passes while keeping seen=3 on west.
    result = report.check(
        groups={
            "max_date_age": {"date": 7, "seen": 3},
            "max_null_count": {"amount": 0},
            "overrides": [{"group": "west", "max_date_age": {"date": 21}}],
            "exclude": ["2019", None],
        }
    )
    if result.verdict != "pass":
        wrong.append(f"override+exclude pass: {result.verdict} {_outcomes(result)}")
    text = str(result)
    line = 'not_applicable: exclude_group [2 groups: "2019"; null]: '
    if line not in text:
        wrong.append(f"text missing {line!r}: {text}")

    # Schema validation on a result with exclude, override, and unmatched override.
    with_typo = report.check(
        groups={
            "max_date_age": {"date": 7},
            "overrides": [
                {"group": "west", "max_date_age": {"date": 21}},
                {"group": "typo", "max_date_age": {"date": 21}},
            ],
            "exclude": ["2019", None, "2018"],
        }
    )
    if with_typo.verdict != "fail":
        wrong.append(f"typo verdict: {with_typo.verdict}")
    jsonschema.Draft202012Validator(json.loads(SCHEMA.read_text(encoding="utf-8"))).validate(
        with_typo.to_dict()
    )

    # Baseline asked for when only an override states a change rule.
    try:
        report.check(groups={"overrides": [{"group": "west", "max_row_count_drop": 10}]})
        wrong.append("override change rule did not ask for baseline")
    except ValueError as exc:
        if "baseline" not in str(exc):
            wrong.append(f"unexpected baseline error: {exc}")

    # CLI route: both text (stderr) and --json (stdout), with policy file and --baseline.
    source = tmp_path / "daily.csv"
    source.write_text(csv_text, encoding="utf-8")
    baseline_path = tmp_path / "baseline.json"
    dp.profile(
        (csv_text + "retired,2026-12-20,2026-12-20,5\n").encode(),
        format="csv",
        group_by="region",
        reference_date="2026-12-20",
    ).save(baseline_path)
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "groups": {
                    "max_date_age": {"date": 7},
                    "forbid_removed": True,
                    "exclude": ["2019", None, "retired"],
                    "overrides": [{"group": "west", "max_date_age": {"date": 21}}],
                }
            }
        ),
        encoding="utf-8",
    )
    code, doc, err = _cli(
        capsys,
        source,
        "--policy",
        policy_path,
        "--baseline",
        baseline_path,
        "--reference-date",
        "2026-12-20",
        "--group-by",
        "region",
    )
    if code != 0 or doc["verdict"] != "pass":
        wrong.append(f"cli pass: code={code} doc={doc}")
    if 'not_applicable: exclude_group [group "retired"]' not in err:
        wrong.append(f"cli stderr missing retired exclude: {err}")

    # CLI text-only output (without --json) also exits 0 and prints excluded groups.
    text_code = entrypoint.main(
        [
            str(source),
            "--policy",
            str(policy_path),
            "--baseline",
            str(baseline_path),
            "--reference-date",
            "2026-12-20",
            "--group-by",
            "region",
        ]
    )
    out_plain, err_plain = capsys.readouterr()
    if (
        text_code != 0
        or out_plain != ""
        or 'exclude_group [2 groups: "2019"; null]' not in err_plain
    ):
        wrong.append(f"cli text-only: code={text_code} out={out_plain!r} err={err_plain!r}")

    # Bad inputs raise ValueError naming the full path.
    for label, groups_arg, fragment in (
        ("empty exclude", {"min_rows": 1, "exclude": []}, "groups.exclude"),
        ("non-list exclude", {"min_rows": 1, "exclude": "2019"}, "groups.exclude"),
        ("nested exclude", {"min_rows": 1, "exclude": [["2019"]]}, "groups.exclude"),
        ("non-list overrides", {"overrides": {"group": "west", "min_rows": 1}}, "groups.overrides"),
        ("no group", {"overrides": [{"min_rows": 1}]}, "groups.overrides"),
        ("no rule", {"overrides": [{"group": "west"}]}, "groups.overrides"),
        ("unknown rule", {"overrides": [{"group": "west", "min_row": 1}]}, "groups.overrides"),
        (
            "conflict 1 vs 1.0",
            {"min_rows": 1, "exclude": ["1"], "overrides": [{"group": 1.0, "min_rows": 2}]},
            "groups.exclude",
        ),
        (
            "dup override 1 vs 1.0",
            {"overrides": [{"group": "1", "min_rows": 1}, {"group": 1.0, "min_rows": 2}]},
            "groups.overrides",
        ),
    ):
        try:
            report.check(groups=groups_arg)
            wrong.append(f"bad input {label}: unexpectedly accepted")
        except ValueError as exc:
            if fragment not in str(exc):
                wrong.append(f"bad input {label}: {exc!r} missing {fragment!r}")

    assert not wrong, "\n".join(wrong)


def test_the_command_line_profiles_overrides_whose_bounds_cross(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "amounts.csv"
    source.write_text("region,amount\nA,100\nA,200\nB,1\nB,60\n", encoding="utf-8")
    policy = tmp_path / "policy.json"
    overrides = [
        {"group": "A", "min_value": {"amount": 100}},
        {"group": "B", "max_value": {"amount": 50}},
    ]
    policy.write_text(json.dumps({"groups": {"overrides": overrides}}), encoding="utf-8")
    code, document, _ = _cli(capsys, source, "--group-by", "region", "--policy", policy)
    assert code == 1
    assert [(check["group"], check["status"]) for check in document["checks"]] == [
        (["A"], "passed"),
        (["B"], "failed"),
    ]


def test_the_summary_puts_failures_before_excluded_groups(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    excluded = [f"x{n}" for n in range(8)]
    source = tmp_path / "rows.csv"
    source.write_text(
        "g,v\n" + "".join(f"{name},\n" for name in excluded) + "z,\n", encoding="utf-8"
    )
    policy: dict[str, Any] = {
        "groups": {
            "max_null_count": {"v": 0},
            "max_date_age": {"v": 1},
            "exclude": [*excluded, "typo", "gone"],
        }
    }
    path = tmp_path / "policy.json"
    path.write_text(json.dumps(policy), encoding="utf-8")
    expected = [
        'failed: max_null_count [v, group "z"]',
        'not_evaluated: max_date_age [v, group "z"]',
        'not_applicable: exclude_group [8 groups: "x0"; "x1"; "x2"; "x3"; "x4"; 3 more]: '
        "the policy leaves this group out of its rules",
        'not_applicable: exclude_group [2 groups: "typo"; "gone"]: '
        "no group in the rows read has this key",
    ]

    def check_lines(text: str) -> list[str]:
        return [line.strip() for line in text.splitlines() if ": " in line and "[" in line]

    result = dp.profile(source, group_by="g").check(**policy)
    texts = {"str": str(result)}
    flags = ["--group-by", "g", "--policy", str(path)]
    assert entrypoint.main([str(source), *flags]) == 1
    texts["one source"] = capsys.readouterr().err
    other = tmp_path / "other.csv"
    other.write_bytes(source.read_bytes())
    entrypoint.main([str(source), str(other), *flags])
    texts["two sources"] = capsys.readouterr().err

    for form, text in texts.items():
        lines = check_lines(text)
        wanted = expected * 2 if form == "two sources" else expected
        assert len(lines) == len(wanted), (form, text)
        for line, start in zip(lines, wanted):
            assert line.startswith(start), (form, text)
    # The document keeps one check per group, in evaluation order.
    codes = [check.code for check in result.checks]
    assert codes.count("exclude_group") == 10


def test_an_excluded_date_is_the_group_the_baseline_names(tmp_path: Path) -> None:
    """#1716: the new data holds no slash dates, so it shows no order."""
    old = dp.profile({"d": ["01/15/2026", "01/02/2026"], "v": [1, 2]}, group_by="d")
    new = dp.profile({"d": ["2026-01-15"], "v": [1]}, group_by="d")
    rules = {"min_rows": 1, "forbid_removed": True, "exclude": ["01/02/2026"]}
    old.save(tmp_path / "old.json")
    for baseline in (old, dp.ProfileReport.load(tmp_path / "old.json")):
        result = new.check(baseline=baseline, groups=rules)
        assert result.verdict == "pass"
        excluded = [check.group for check in result.checks if check.code == "exclude_group"]
        assert excluded == [("2026-01-02",)]


def test_an_excluded_decimal_is_the_group_a_float_baseline_names() -> None:
    """A decimal column keeps every digit and a float column does not."""
    long = "0.299999999999999990"
    old = dp.profile(pa.table({"k": [float(long), 2.0], "v": [1, 2]}), group_by="k")
    keys = pa.array([Decimal("2")], pa.decimal128(30, 20))
    new = dp.profile(pa.table({"k": keys, "v": [1]}), group_by="k")
    result = new.check(baseline=old, groups={"forbid_removed": True, "exclude": [long]})
    removed = [check.group for check in result.checks if check.code == "forbid_removed_group"]
    assert removed == [("2",)]

    # The decimal baseline holds the long number and 0.3 as two groups.
    keys = pa.array([Decimal(long), Decimal("0.3")], pa.decimal128(30, 20))
    old = dp.profile(pa.table({"k": keys, "v": [1, 2]}), group_by="k")
    new = dp.profile(pa.table({"k": [2.0], "v": [1]}), group_by="k")
    result = new.check(baseline=old, groups={"forbid_removed": True, "exclude": [long]})
    removed = [check.group for check in result.checks if check.code == "forbid_removed_group"]
    assert removed == [("0.3",)]


def test_a_long_decimal_in_an_object_column_names_one_group() -> None:
    """A pandas object column of decimals declares no decimal type."""
    long = "0.29999999999999999"
    keys = [Decimal(long), Decimal("0.3"), Decimal("2")]
    both = dp.profile(pd.DataFrame({"k": keys, "v": [1, 2, 3]}, dtype=object), group_by="k")
    one = dp.profile(pd.DataFrame({"k": [Decimal("2")], "v": [1]}, dtype=object), group_by="k")
    removed = one.check(baseline=both, groups={"forbid_removed": True, "exclude": [long]})
    assert [check.group for check in removed.violations] == [("0.3",)]
    small = both.check(groups={"min_rows": 2, "exclude": [long]})
    assert [check.group for check in small.violations] == [("0.3",), ("2",)]


def test_a_required_long_number_names_the_group_it_matches() -> None:
    long = "0.29999999999999999"
    frame = pd.DataFrame({"k": [Decimal(long), Decimal("2")], "v": [1, 2]}, dtype=object)
    result = dp.profile(frame, group_by="k").check(groups={"require": [long, "0.3"]})
    found = [
        (check.group, check.status) for check in result.checks if check.code == "require_group"
    ]
    assert found == [((long,), "passed"), (("0.3",), "failed")]


def test_a_group_of_containers_is_nested_on_every_input(tmp_path: Path) -> None:
    """#1716: a column that mixes objects and text, read group by group."""
    records = [
        {"region": "A", "meta": {"x": 1}},
        {"region": "B", "meta": "plain"},
        {"region": "A", "meta": [2]},
        {"region": "C", "meta": {"x": 1}},
        {"region": "C", "meta": "both"},
        {"region": "D", "meta": None},
        {"region": "A", "meta": None},
    ]
    lines = "\n".join(json.dumps(record) for record in records).encode()
    frame = pd.DataFrame(records)
    wrong = []
    for threads in (1, 3):
        reports = {
            "jsonl": dp.profile(lines, format="jsonl", group_by="region", threads=threads),
            "json": dp.profile(
                json.dumps(records).encode(), format="json", group_by="region", threads=threads
            ),
            "pandas": dp.profile(frame, group_by="region", threads=threads),
            "records": dp.profile(records, group_by="region", threads=threads),
            "columns": dp.profile(
                {name: [record[name] for record in records] for name in records[0]},
                group_by="region",
                threads=threads,
            ),
        }
        columns = {
            route: {
                item["key"][0]: {
                    key: value
                    for key, value in item["column_profiles"][1].items()
                    if key not in ("native_type", "declared_type")
                }
                for item in json.loads(report.to_json())["groups"]["items"]
            }
            for route, report in reports.items()
        }
        types = {key: column["data_type"] for key, column in columns["jsonl"].items()}
        assert types == {"A": "Nested", "B": "String", "C": "String", "D": "String"}
        wrong += [
            (threads, route, key, column, columns["jsonl"][key])
            for route, groups in columns.items()
            for key, column in groups.items()
            if column != columns["jsonl"][key]
        ]
    assert not wrong

    # A first batch that is one group, then text in another.
    alone = dp.profile(pd.DataFrame(records[:1]), group_by="region")
    assert json.loads(alone.to_json())["groups"]["items"][0]["column_profiles"][1]["data_type"] == (
        "Nested"
    )
