"""Per-column baseline rules pair a column whose header was only trimmed (#1631).

``tests/it/baseline_trimmed_names.rs`` is the Rust twin.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import dataprof as dp
import jsonschema
import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def schema_validator() -> Any:
    path = REPO_ROOT / "docs/schema/gate-result.v1.schema.json"
    schema = json.loads(path.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(schema)
    return jsonschema.Draft202012Validator(schema)


@dataclass(frozen=True)
class _RuleCase:
    label: str
    code: str
    base_name: str
    cur_name: str
    base_rows: str
    cur_rows: str
    ref_date: str | None = None

    def policy_kwargs(self, column: str) -> dict[str, Any]:
        if self.code == "forbid_value_changes":
            return {"forbid_value_changes": [column]}
        if self.code == "max_null_percentage_increase":
            return {"max_null_percentage_increase": {column: 0.0}}
        if self.code == "max_null_count_increase":
            return {"max_null_count_increase": {column: 0}}
        if self.code == "max_distinct_drop":
            return {"max_distinct_drop": {column: 0.0}}
        if self.code == "max_mean_change":
            return {"max_mean_change": {column: 0.0}}
        if self.code in ("forbid_date_regression", "forbid_date_format_changes"):
            return {self.code: [column]}
        if self.code == "max_date_lag_increase":
            return {"max_date_lag_increase": {column: 0}}
        raise AssertionError(f"unexpected rule {self.code}")


_RULES = (
    _RuleCase(
        label="forbid_value_changes",
        code="forbid_value_changes",
        base_name="GDP",
        cur_name="GDP",
        base_rows="1948,422621\n1949,430000\n",
        cur_rows="1948,455134\n1949,430000\n",
    ),
    _RuleCase(
        label="max_null_percentage_increase",
        code="max_null_percentage_increase",
        base_name="GDP",
        cur_name="GDP",
        base_rows="1948,10\n1949,20\n1950,30\n1951,40\n",
        cur_rows="1948,10\n1949,\n1950,30\n1951,40\n",
    ),
    _RuleCase(
        label="max_null_count_increase",
        code="max_null_count_increase",
        base_name="GDP",
        cur_name="GDP",
        base_rows="1948,10\n1949,20\n1950,30\n1951,40\n",
        cur_rows="1948,10\n1949,\n1950,30\n1951,40\n",
    ),
    _RuleCase(
        label="max_distinct_drop",
        code="max_distinct_drop",
        base_name="GDP",
        cur_name="GDP",
        base_rows="1,a\n2,b\n3,c\n4,d\n",
        cur_rows="1,a\n2,a\n3,a\n4,a\n",
    ),
    _RuleCase(
        label="max_mean_change",
        code="max_mean_change",
        base_name="GDP",
        cur_name="GDP",
        base_rows="1948,10\n1949,20\n",
        cur_rows="1948,10\n1949,30\n",
    ),
    _RuleCase(
        label="forbid_date_format_changes",
        code="forbid_date_format_changes",
        base_name="published_at",
        cur_name="published_at",
        base_rows="1,2026-06-01\n2,2026-06-10\n",
        cur_rows="1,06/01/2026\n2,06/15/2026\n",
        ref_date="2026-06-12",
    ),
    _RuleCase(
        label="forbid_date_regression",
        code="forbid_date_regression",
        base_name="published_at",
        cur_name="published_at",
        base_rows="1,2026-06-01\n2,2026-06-10\n",
        cur_rows="1,2026-06-01\n2,2026-06-05\n",
        ref_date="2026-06-12",
    ),
    _RuleCase(
        label="max_date_lag_increase",
        code="max_date_lag_increase",
        base_name="published_at",
        cur_name="published_at",
        base_rows="1,2026-06-01\n2,2026-06-10\n",
        cur_rows="1,2026-06-01\n2,2026-06-05\n",
        ref_date="2026-06-12",
    ),
)


def _profile_csv(tmp_path: Path, name: str, text: str, ref_date: str | None) -> dp.ProfileReport:
    path = tmp_path / f"{name}.csv"
    path.write_text(text, encoding="utf-8")
    if ref_date is not None:
        return dp.profile(path, reference_date=ref_date)
    return dp.profile(path)


def _only_check(result: dp.QualityGateResult, code: str) -> dp.QualityCheck:
    matches = [check for check in result.checks if check.code == code]
    assert len(matches) == 1, f"expected one {code} check, got {matches}"
    return matches[0]


def test_every_per_column_baseline_rule_pairs_trimmed_headers(
    tmp_path: Path, schema_validator: Any
) -> None:
    paddings = (
        ("leading_space", lambda s: f" {s}"),
        ("trailing_space", lambda s: f"{s} "),
        ("tab", lambda s: f"\t{s}\t"),
    )
    wrong: list[str] = []
    for idx, rule in enumerate(_RULES):
        for pad_kind, pad in paddings:
            padded = pad(rule.base_name)
            for direction, base_header, cur_header in (
                ("baseline_padded", padded, rule.cur_name),
                ("current_padded", rule.base_name, padded),
            ):
                base = _profile_csv(
                    tmp_path,
                    f"b_{idx}_{pad_kind}_{direction}",
                    f"year,{base_header}\n{rule.base_rows}",
                    rule.ref_date,
                )
                cur = _profile_csv(
                    tmp_path,
                    f"c_{idx}_{pad_kind}_{direction}",
                    f"year,{cur_header}\n{rule.cur_rows}",
                    rule.ref_date,
                )
                result = cur.check(baseline=base, **rule.policy_kwargs(cur_header))
                schema_validator.validate(result.to_dict())
                check = _only_check(result, rule.code)
                doc = check.to_dict()
                if (
                    result.verdict != "fail"
                    or check.status != "failed"
                    or check.column != cur_header
                    or check.baseline_column != base_header
                    or doc.get("baseline_column") != base_header
                ):
                    wrong.append(
                        f"({rule.label}, {pad_kind}, {direction}): "
                        f"verdict={result.verdict!r} status={check.status!r} "
                        f"col={check.column!r} baseline_col={check.baseline_column!r} doc={doc!r}"
                    )
    assert not wrong, "\n".join(wrong)


def test_ambiguous_trimmed_match_stays_not_evaluated_and_names_candidates(
    tmp_path: Path, schema_validator: Any
) -> None:
    wrong: list[str] = []
    for idx, rule in enumerate(_RULES):
        cand_a = f" {rule.base_name}"
        cand_b = f"{rule.base_name} "
        rows = "".join(f"{line},{line.split(',', 1)[1]}\n" for line in rule.base_rows.splitlines())
        base = _profile_csv(
            tmp_path, f"amb_b_{idx}", f"year,{cand_a},{cand_b}\n{rows}", rule.ref_date
        )
        cur = _profile_csv(
            tmp_path, f"amb_c_{idx}", f"year,{rule.cur_name}\n{rule.cur_rows}", rule.ref_date
        )
        result = cur.check(baseline=base, **rule.policy_kwargs(rule.cur_name))
        schema_validator.validate(result.to_dict())
        check = _only_check(result, rule.code)
        doc = check.to_dict()
        if (
            result.verdict != "inconclusive"
            or check.reason != {"reason": "not_in_baseline"}
            or check.baseline_column is not None
            or "baseline_column" in doc
            or repr(cand_a).replace("'", '"') not in check.message
            or repr(cand_b).replace("'", '"') not in check.message
        ):
            wrong.append(
                f"({rule.label}): verdict={result.verdict!r} reason={check.reason!r} "
                f"baseline_col={check.baseline_column!r} msg={check.message!r}"
            )
    assert not wrong, "\n".join(wrong)


def test_exact_match_wins_without_disclosure(tmp_path: Path) -> None:
    wrong: list[str] = []
    for idx, rule in enumerate(_RULES):
        padded = f" {rule.base_name}"
        rows = "".join(
            f"{cur_line},{old_line.split(',', 1)[1]}\n"
            for cur_line, old_line in zip(
                rule.cur_rows.splitlines(), rule.base_rows.splitlines(), strict=True
            )
        )
        base = _profile_csv(
            tmp_path,
            f"exact_b_{idx}",
            f"year,{rule.base_name},{padded}\n{rows}",
            rule.ref_date,
        )
        cur = _profile_csv(
            tmp_path, f"exact_c_{idx}", f"year,{rule.cur_name}\n{rule.cur_rows}", rule.ref_date
        )
        result = cur.check(baseline=base, **rule.policy_kwargs(rule.cur_name))
        check = _only_check(result, rule.code)
        doc = check.to_dict()
        if (
            result.verdict != "pass"
            or check.status != "passed"
            or check.baseline_column is not None
            or "baseline_column" in doc
        ):
            wrong.append(
                f"({rule.label}): verdict={result.verdict!r} status={check.status!r} "
                f"baseline_col={check.baseline_column!r} doc={doc!r}"
            )
    assert not wrong, "\n".join(wrong)


def test_old_padded_name_stays_column_not_profiled(tmp_path: Path) -> None:
    base = _profile_csv(tmp_path, "old_b", "year, GDP\n1948,422621\n", None)
    cur = _profile_csv(tmp_path, "old_c", "year,GDP\n1948,455134\n", None)
    result = cur.check(baseline=base, forbid_value_changes=[" GDP"])
    check = _only_check(result, "forbid_value_changes")
    assert result.verdict == "inconclusive"
    assert check.reason == {"reason": "column_not_profiled"}
    assert check.baseline_column is None
    assert "baseline_column" not in check.to_dict()


def test_forbid_removed_and_added_columns_unchanged(tmp_path: Path) -> None:
    base = _profile_csv(tmp_path, "set_b", "year, GDP\n1948,422621\n", None)
    cur = _profile_csv(tmp_path, "set_c", "year,GDP\n1948,455134\n", None)
    result = cur.check(baseline=base, forbid_removed_columns=True, forbid_added_columns=True)
    assert result.verdict == "fail"
    removed = [c for c in result.checks if c.code == "forbid_removed_column" and c.column == " GDP"]
    assert len(removed) == 1
    assert removed[0].status == "failed"
    assert removed[0].baseline_column is None
    added = [c for c in result.checks if c.code == "forbid_added_column" and c.column == "GDP"]
    assert len(added) == 1
    assert added[0].status == "failed"
    assert added[0].baseline_column is None


def test_summary_names_the_baseline_column_it_read(tmp_path: Path) -> None:
    base = tmp_path / "base.csv"
    cur = tmp_path / "cur.csv"
    base.write_text("year, GDP\n1948,422621\n1949,430000\n")
    cur.write_text("year,GDP\n1948,455134\n1949,430000\n")
    result = dp.profile(cur).check(baseline=dp.profile(base), forbid_value_changes=["GDP"])
    assert result.verdict == "fail"
    assert "(baseline column ' GDP')" in str(result)


@pytest.mark.parametrize(
    "rule",
    [
        {"max_null_percentage_increase": {"*": 0}},
        {"max_null_count_increase": {"*": 0}},
        {"max_distinct_drop": {"*": 0}},
    ],
    ids=lambda rule: next(iter(rule)),
)
def test_wildcard_rules_read_trimmed_pairs(tmp_path: Path, rule: dict[str, Any]) -> None:
    base = tmp_path / "base.csv"
    cur = tmp_path / "cur.csv"
    base.write_text("id, GDP\n1,10\n2,20\n3,30\n4,40\n")
    cur.write_text("id,GDP\n1,10\n2,\n3,10\n4,10\n")
    result = dp.profile(cur).check(baseline=dp.profile(base), **rule)
    paired = [check for check in result.checks if check.column == "GDP"]
    assert [(c.status, c.baseline_column) for c in paired] == [("failed", " GDP")]


def test_baseline_column_is_the_last_positional_field() -> None:
    """Callers building a check by position keep their arguments' meaning."""
    check = dp.QualityCheck(
        "min_score",
        {"comparison": ">=", "value": 80},
        "column",
        {},
        "passed",
        "passed",
        "GDP",
        "completeness",
    )
    assert check.dimension == "completeness"
    assert check.baseline_column is None


def test_current_ambiguity_is_not_evaluated() -> None:
    wrong = []
    for rule in _RULES:
        for old, left, right in [
            ("sku  ", "sku", " sku"),
            ("sku", " sku", "sku "),
            (" sku ", " sku", "sku "),
            ("  ", " ", "\t"),
        ]:
            baseline = dp.profile({old: [1, 2]})
            current = dp.profile({left: [1, 2], right: [1, None]})
            names = [left, right]
            if rule.code in {
                "max_null_count_increase",
                "max_null_percentage_increase",
                "max_distinct_drop",
            }:
                names.append("*")
            for name in names:
                result = current.check(baseline=baseline, **rule.policy_kwargs(name))
                if (
                    result.verdict != "inconclusive"
                    or len(result.checks) != (2 if name == "*" else 1)
                    or any(
                        c.status != "not_evaluated"
                        or c.reason != {"reason": "not_in_baseline"}
                        or c.baseline_column is not None
                        or any(json.dumps(n) not in c.message for n in (left, right))
                        for c in result.checks
                    )
                ):
                    wrong.append((rule.code, old, name, result.checks))
    assert not wrong, wrong


def test_command_line_ambiguous_current_headers(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from dataprof.check import __main__ as entrypoint

    baseline = tmp_path / "old.json"
    dp.profile({"sku  ": [1, 2]}).save(baseline)
    path = tmp_path / "new.csv"
    path.write_text("sku, sku\n1,1\n2,\n", encoding="utf-8")
    code = entrypoint.main(
        [str(path), "--baseline", str(baseline), "--max-null-count-increase", "*=0", "--json"]
    )
    result = json.loads(capsys.readouterr().out)
    assert code == 2 and result["verdict"] == "inconclusive"
    assert [c["status"] for c in result["checks"]] == ["not_evaluated"] * 2


def test_exact_name_keeps_its_pair_and_other_candidate_is_disclosed() -> None:
    baseline = dp.profile({"sku": [1, 2]})
    current = dp.profile({"sku": [1, 2], " sku": [1, None]})
    result = current.check(baseline=baseline, max_null_count_increase={"*": 0})
    assert [(c.column, c.status) for c in result.checks] == [
        ("sku", "passed"),
        (" sku", "not_evaluated"),
    ]


def test_single_padded_candidate_on_both_sides() -> None:
    wrong = []
    for rule in _RULES:
        values: list[Any] = ["2026-01-03", "2026-01-04"]
        if rule.code == "max_mean_change":
            values = [3, 4]
        baseline = dp.profile({" sku": values}, reference_date="2026-01-05")
        current = dp.profile({"sku ": values}, reference_date="2026-01-05")
        names = ["sku "]
        if rule.code in {
            "max_null_count_increase",
            "max_null_percentage_increase",
            "max_distinct_drop",
        }:
            names.append("*")
        for name in names:
            result = current.check(baseline=baseline, **rule.policy_kwargs(name))
            if result.verdict != "pass" or [c.baseline_column for c in result.checks] != [" sku"]:
                wrong.append((rule.code, name, result.checks))
    assert not wrong, wrong


def test_both_ambiguous_sides_are_named() -> None:
    baseline = dp.profile({"sku  ": [1, 2], "  sku": [1, 2]})
    current = dp.profile({"sku": [1, 2], " sku": [1, None]})
    result = current.check(baseline=baseline, max_null_count_increase={"*": 0})
    assert result.verdict == "inconclusive" and len(result.checks) == 2
    for check in result.checks:
        assert check.reason == {"reason": "not_in_baseline"}
        assert all(json.dumps(name) in check.message for name in ("sku  ", "  sku", "sku", " sku"))


def test_ambiguous_names_do_not_carry_date_lag() -> None:
    dates = ["2026-01-01", "2026-01-02"]
    baseline = dp.profile({"day  ": dates}, reference_date="2026-01-03")
    current = dp.profile({"day": dates, " day": dates}, reference_date="2026-01-06")
    promoted = current.for_promotion(baseline)
    assert json.loads(promoted.to_json())["date_lag_days"] == {"day": 4, " day": 4}


def test_trimmed_pairing_needs_every_column_on_both_sides() -> None:
    # A projection can hide the exact name, so only exact names pair (#1643).
    source = {"x": [90, 91], " x": [1, 2]}
    current = dp.profile({"x": [1, 2]})
    projected = current.check(
        baseline=dp.profile(source, columns=[" x"]), forbid_value_changes=["x"]
    )
    assert projected.verdict == "inconclusive"
    assert 'baseline did not profile every column of its source, so a column named "x"' in (
        projected.checks[0].message
    )
    full = current.check(baseline=dp.profile(source), forbid_value_changes=["x"])
    assert full.verdict == "fail"

    hidden_current = dp.profile({"x": [90], " x": [1]}, columns=[" x"]).check(
        baseline=dp.profile({"x": [1]}), forbid_value_changes=[" x"]
    )
    assert hidden_current.verdict == "inconclusive"
    # The current report may hide the baseline's exact name, not its own.
    assert 'current report did not profile every column of its source, so a column named "x"' in (
        hidden_current.checks[0].message
    )

    old = {"day": ["2026-01-02"], " day": ["2026-01-01"]}
    baseline = dp.profile(old, columns=[" day"], reference_date="2026-01-02")
    new = dp.profile({"day": ["2026-01-01"]}, reference_date="2026-01-05")
    assert new.check(baseline=baseline, forbid_date_regression=["day"]).verdict == "inconclusive"
    lags = json.loads(new.for_promotion(baseline).to_json())["date_lag_days"]
    assert lags == json.loads(new.to_json())["date_lag_days"] == {"day": 4}

    trimmed = dp.profile({"sku": [1, 2]}).check(
        baseline=dp.profile({"sku ": [1, 2]}), forbid_value_changes=["sku"]
    )
    assert (trimmed.verdict, trimmed.checks[0].baseline_column) == ("pass", "sku ")
