"""Replay the released 0.15.1 reports through the current gates (#1633)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import dataprof as dp

CORPUS = Path(__file__).parents[2] / "tests/fixtures/baseline_date_forms_upgrade"
SOURCE = CORPUS / "baseline-date-forms.csv"
REFERENCE = "2026-12-19"
UNAFFECTED = ["active", "quantity", "amount", "city", "iso"]
REACHABLE = ["compact8", "ym", "two_digit", "compact10"]
FORMS = ("canonical", "flat")
DATE_FORMS = {"reason": "definition_not_comparable", "definition": "date_forms"}
NO_BASELINE_VALUE = {"reason": "not_in_baseline"}


def _baseline(form: str, name: str = "baseline-date-forms") -> Path:
    return CORPUS / f"{name}-0.15.1.{form}.report.json"


def test_fingerprints_compare_only_unaffected_columns(tmp_path: Path):
    identical = dp.profile(SOURCE, reference_date=REFERENCE)
    changed_source = tmp_path / "changed.csv"
    changed_source.write_text(
        "active,quantity,compact8,amount,city,iso,ym,two_digit,compact10\n"
        "false,3,20260110,3.25,Bonn,2026-01-12,2026-01,15/03/26,2026011012\n"
        "false,4,20260199,4.50,Lima,2026-01-13,2026-02,16/04/26,2026011112\n",
        encoding="utf-8",
    )
    changed = dp.profile(changed_source, reference_date=REFERENCE)
    wrong = []
    for form in FORMS:
        baseline = dp.ProfileReport.load(_baseline(form))
        safe = identical.check(baseline=baseline, forbid_value_changes=["active", "quantity"])
        if safe.verdict != "pass":
            wrong.append(f"{form}/active + quantity: {safe.verdict}")
        for label, current, expected in (
            ("identical", identical, "passed"),
            ("changed", changed, "failed"),
        ):
            result = current.check(baseline=baseline, forbid_value_changes=UNAFFECTED + REACHABLE)
            actual = {check.column: (check.status, check.reason) for check in result.checks}
            for name in UNAFFECTED + REACHABLE:
                want = ("not_evaluated", DATE_FORMS) if name in REACHABLE else (expected, None)
                if actual.get(name) != want:
                    wrong.append(
                        f"{form}/{label}/forbid_value_changes/{name}: {actual.get(name)} != {want}"
                    )
    assert not wrong, "\n".join(wrong)


def test_native_date_fingerprints_compare_without_pattern_evidence():
    corpus = CORPUS.parent / "release_baselines"
    baseline = dp.ProfileReport.load(corpus / "typed.parquet.report.json")
    current = dp.profile(corpus / "typed.parquet", metrics=["schema"], reference_date=REFERENCE)
    result = current.check(baseline=baseline, forbid_value_changes=["day"])
    assert result.verdict == "pass", str(result)


def test_other_date_forms_baseline_rules(tmp_path: Path):
    identical = dp.profile(SOURCE, reference_date=REFERENCE)
    header, *rows = SOURCE.read_text(encoding="utf-8").splitlines()
    reordered_source = tmp_path / "reordered.csv"
    reordered_source.write_text("\n".join([header, *reversed(rows)]) + "\n", encoding="utf-8")
    reordered = dp.profile(reordered_source, reference_date=REFERENCE)
    changed_source = tmp_path / "changed.csv"
    changed_source.write_text(
        SOURCE.read_text(encoding="utf-8").replace("true,1,", "true,3,", 1), encoding="utf-8"
    )
    changed = dp.profile(changed_source, reference_date=REFERENCE)
    wrong = []
    for form in FORMS:
        baseline = dp.ProfileReport.load(_baseline(form))
        result = identical.check(
            baseline=baseline,
            max_quality_score_drop=0,
            max_dimension_score_drops={"consistency": 0, "timeliness": 0, "uniqueness": 0},
            forbid_date_regression=["iso", "ym"],
            max_date_lag_increase={"iso": 0, "ym": 0},
        )
        actual = {
            (check.code, check.column or check.dimension): (check.status, check.reason)
            for check in result.checks
        }
        expected = {
            ("max_quality_score_drop", None): ("not_evaluated", DATE_FORMS),
            ("max_dimension_score_drop", "consistency"): ("not_evaluated", DATE_FORMS),
            ("max_dimension_score_drop", "timeliness"): ("not_evaluated", DATE_FORMS),
            ("max_dimension_score_drop", "uniqueness"): ("passed", None),
            ("forbid_date_regression", "iso"): (
                "not_evaluated",
                DATE_FORMS if form == "canonical" else NO_BASELINE_VALUE,
            ),
            ("forbid_date_regression", "ym"): ("not_evaluated", NO_BASELINE_VALUE),
            ("max_date_lag_increase", "iso"): ("not_evaluated", NO_BASELINE_VALUE),
            ("max_date_lag_increase", "ym"): ("not_evaluated", NO_BASELINE_VALUE),
        }
        for key, want in expected.items():
            if actual.get(key) != want:
                wrong.append(f"{form}/{key}: {actual.get(key)} != {want}")
        for label, report, want in (
            ("reordered", reordered, ("not_evaluated", DATE_FORMS)),
            ("quantity changed", changed, ("passed", None)),
        ):
            [check] = report.check(baseline=baseline, max_unchanged_days=0).checks
            if (check.status, check.reason) != want:
                wrong.append(
                    f"{form}/{label}/max_unchanged_days: {check.status}, {check.reason} != {want}"
                )
    assert not wrong, "\n".join(wrong)


def test_starter_column_types_skip_reachable_columns():
    wrong = []
    for form in FORMS:
        policy = dp.ProfileReport.load(_baseline(form)).starter_policy()
        types = policy.get("column_types", {})
        for name, dtype in {
            "active": "boolean",
            "quantity": "integer",
            "amount": "float",
            "city": "string",
            "iso": "date",
            **dict.fromkeys(REACHABLE),
        }.items():
            if types.get(name) != dtype:
                wrong.append(f"{form}/column_type/{name}: {types.get(name)} != {dtype}")
    assert not wrong, "\n".join(wrong)


def test_starter_date_regression_requires_the_current_grammar():
    name = "baseline-date-forms-clean"
    current = dp.profile(CORPUS / f"{name}.csv", reference_date=REFERENCE)
    wrong = []
    for form in FORMS:
        policy = dp.ProfileReport.load(_baseline(form, name)).starter_policy()
        if "forbid_date_regression" in policy:
            wrong.append(f"{form}/forbid_date_regression: {policy['forbid_date_regression']}")
    assert current.starter_policy()["forbid_date_regression"] == ["created_at"]
    assert not wrong, "\n".join(wrong)


def test_starter_date_regression_keeps_native_date_columns():
    # typed.parquet.report.json records an older grammar; its date32 column
    # parses no text, so the gate compares it across grammars.
    corpus = CORPUS.parent / "release_baselines"
    baseline = dp.ProfileReport.load(corpus / "typed.parquet.report.json")
    assert (baseline.metric_semantics or {}).get("date_forms") == "month_name_dates"
    assert baseline.starter_policy().get("forbid_date_regression") == ["day"]
    current = dp.profile(corpus / "typed.parquet", reference_date=REFERENCE)
    result = current.check(baseline=baseline, forbid_date_regression=["day"])
    assert [(c.column, c.status) for c in result.checks] == [("day", "passed")]


def test_cli_names_the_rules_an_older_grammar_left_out(tmp_path: Path):
    wrong = []
    for name, expected in (
        ("baseline-date-forms-clean", "left out forbid_date_regression for created_at"),
        ("baseline-date-forms-dates", "left out column_types for "),
    ):
        written = tmp_path / f"{name}.policy.json"
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                "dataprof.check",
                str(CORPUS / f"{name}.csv"),
                "--baseline",
                str(_baseline("canonical", name)),
                "--reference-date",
                REFERENCE,
                "--write-policy",
                str(written),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if expected not in run.stderr or "derive the policy again" not in run.stderr:
            wrong.append(f"{name}: exit {run.returncode}\n{run.stderr}")
    assert not wrong, "\n".join(wrong)


def test_cli_names_the_left_out_rules_per_source_of_a_directory(tmp_path: Path):
    name = "baseline-date-forms-clean"
    (tmp_path / f"{name}.csv.json").write_bytes(_baseline("canonical", name).read_bytes())
    run = subprocess.run(
        [sys.executable, "-m", "dataprof.check", str(CORPUS / f"{name}.csv")]
        + ["--baseline", str(tmp_path), "--reference-date", REFERENCE],
        capture_output=True,
        text=True,
        check=False,
    )
    assert f"left out forbid_date_regression for created_at in {CORPUS / name}.csv" in run.stderr


def test_cli_accepts_and_promotes_both_upgrade_inputs(tmp_path: Path):
    wrong = []
    for form in FORMS:
        for name in ("baseline-date-forms-dates", "baseline-date-forms-clean"):
            target = tmp_path / f"{name}.{form}.promoted.json"
            args = [
                sys.executable,
                "-m",
                "dataprof.check",
                str(CORPUS / f"{name}.csv"),
                "--baseline",
                str(_baseline(form, name)),
                "--reference-date",
                REFERENCE,
                "--promote",
                str(target),
            ]
            run = subprocess.run(args, capture_output=True, text=True, check=False)
            if run.returncode != 0 or not target.exists():
                wrong.append(f"{form}/{name}: exit {run.returncode}\n{run.stdout}\n{run.stderr}")
            elif (dp.ProfileReport.load(target).metric_semantics or {}).get(
                "date_forms"
            ) != "two_digit_years":
                wrong.append(f"{form}/{name}: promoted report lacks the current grammar")
    assert not wrong, "\n".join(wrong)


def test_columns_no_date_form_reads_keep_their_rules(tmp_path: Path):
    # Full UUID or email coverage proves the grammar change cannot reach the
    # column (#1644): identical data decides, and the starter keeps the type.
    name = "baseline-date-forms-ids"
    current = dp.profile(CORPUS / f"{name}.csv", reference_date=REFERENCE)
    changed = tmp_path / "changed.csv"
    changed.write_text("id,email\n10,ana@example.com\n20,bo@example.org\n", encoding="utf-8")
    wrong = []
    for form in FORMS:
        baseline = dp.ProfileReport.load(_baseline(form, name))
        result = current.check(baseline=baseline, forbid_value_changes=["id", "email"])
        if result.verdict != "pass":
            wrong.append(f"{form}/forbid_value_changes: {result.verdict}")
        types = baseline.starter_policy().get("column_types")
        if types != {"id": "string", "email": "string"}:
            wrong.append(f"{form}/column_types: {types}")
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                "dataprof.check",
                str(changed),
                "--baseline",
                str(_baseline(form, name)),
                "--reference-date",
                REFERENCE,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if run.returncode != 1:
            wrong.append(f"{form}/cli: exit {run.returncode}\n{run.stderr}")
    assert not wrong, "\n".join(wrong)
