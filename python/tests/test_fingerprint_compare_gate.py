"""Value fingerprint comparison and the opt-in baseline rule (#1347)."""

import json

import dataprof as dp
import pytest
from dataprof.check import __main__ as entrypoint


@pytest.mark.parametrize("form", ["flat", "canonical"])
@pytest.mark.parametrize("definition", ["missing", "same"])
def test_fingerprint_definition_controls_comparison_and_gate(form, definition):
    baseline = dp.profile({"v": [1, 2]})
    today = dp.profile({"v": [1, 3]})
    document = baseline.to_dict() if form == "flat" else json.loads(baseline.to_json())
    semantics = document["metric_semantics"]
    # This unrelated definition is never needed to compare fingerprints.
    del semantics["text_length_unit"]
    if definition == "missing":
        del semantics["column_fingerprint"]

    restored = dp.ProfileReport.from_json(json.dumps(document))
    assert restored.metric_semantics == semantics
    assert today.compare(restored)["columns"]["v"]["fingerprint_changed"] is (
        True if definition == "same" else None
    )
    gate = today.check(baseline=restored, forbid_value_changes=["v"])
    check = gate.checks[0]
    if definition == "same":
        assert gate.verdict == "fail"
        assert check.status == "failed"
    else:
        assert gate.verdict == "inconclusive"
        assert check.status == "not_evaluated"
        assert check.reason == {
            "reason": "definition_not_comparable",
            "definition": "column_fingerprint",
        }
    assert json.loads(gate.to_json()) == gate.to_dict()
    assert check.expected == {"comparison": "unchanged"}


@pytest.mark.parametrize(
    ("values", "options", "description"),
    [
        ([1, 2], {"max_rows": 1}, "stopped before the source was exhausted"),
        (["12/31/2024", "31/12/2024"], {}, "mixed slash-date order"),
        (["1234567890123456789012345678901234567891"], {}, "did not record why"),
        ([[1], None], {}, "nested values"),
    ],
)
def test_fingerprint_unavailability_names_the_side_and_cause(values, options, description):
    complete = dp.profile({"v": [1, 2]})
    unavailable = dp.profile({"v": values}, **options)
    assert unavailable["v"].fingerprint is None
    # The flat summary keeps no date statistics, so it cannot name a mixed order.
    flat_description = "did not record why" if "slash" in description else description
    for side, a, b, expected in [
        ("current", complete, unavailable, description),
        ("baseline", dp.ProfileReport.from_json(unavailable.to_json()), complete, description),
        ("baseline", dp.ProfileReport.from_dict(unavailable.to_dict()), complete, flat_description),
    ]:
        assert a.compare(b)["columns"]["v"]["fingerprint_changed"] is None
        for scope in ("observed", "full_source"):
            gate = b.check(baseline=a, forbid_value_changes=["v"], scope=scope)
            assert gate.verdict == "inconclusive"
            check = gate.unevaluated[0]
            assert check.reason is not None
            assert check.reason["reason"] == "fingerprint_unavailable"
            assert expected in check.reason[f"{side}_cause"]


def test_fingerprint_absent_in_older_summary():
    report = dp.profile({"v": [1, 2]})
    summary = report.to_dict()
    del summary["columns"][0]["fingerprint"]
    del summary["metric_semantics"]["column_fingerprint"]
    baseline = dp.ProfileReport.from_dict(summary)
    assert report.compare(baseline)["columns"]["v"]["fingerprint_changed"] is None
    gate = report.check(baseline=baseline, forbid_value_changes=["v"])
    assert gate.verdict == "inconclusive"
    assert gate.unevaluated[0].reason == {
        "reason": "fingerprint_unavailable",
        "baseline_cause": "the report did not record the fingerprint definition",
    }


@pytest.mark.parametrize("form", ["flat", "canonical"])
def test_unknown_fingerprint_definition_fails_to_load(form):
    report = dp.profile({"v": [1, 2]})
    document = report.to_dict() if form == "flat" else json.loads(report.to_json())
    document["metric_semantics"]["column_fingerprint"] = "future_fingerprint_v2"
    with pytest.raises(ValueError):
        dp.ProfileReport.from_json(json.dumps(document))


def test_fingerprint_unavailability_does_not_guess_from_the_declared_type():
    report = dp.profile({"v": [None]})
    summary = report.to_dict()
    column = summary["columns"][0]
    del column["fingerprint"]
    column["native_type"] = {"system": "postgresql", "name": "BYTEA"}
    baseline = dp.ProfileReport.from_dict(summary)
    gate = report.check(baseline=baseline, forbid_value_changes=["v"])
    assert gate.verdict == "inconclusive"
    assert gate.unevaluated[0].reason == {
        "reason": "fingerprint_unavailable",
        "baseline_cause": "the report did not record why the fingerprint is absent",
    }


def test_fingerprint_rule_only_checks_requested_columns_against_a_baseline():
    a = dp.profile({"v": [1, 2], "only_a": [1, 2]})
    b = dp.profile({"v": [1, 3], "only_b": [1, 2]})
    with pytest.raises(ValueError, match="needs a baseline"):
        b.check(forbid_value_changes=["v"])
    first = b.check(forbid_value_changes=["v"], allow_missing_baseline=True)
    assert first.verdict == "pass"
    assert first.checks[0].status == "not_applicable"
    assert first.baseline is None
    assert {finding.code for finding in b.findings()}.isdisjoint(
        {"forbid_value_changes", "fingerprint_changed"}
    )

    gate = b.check(baseline=a, forbid_value_changes=["only_a", "only_b", "*", "only_b"])
    assert gate.verdict == "inconclusive"
    assert {c.column: c.reason for c in gate.checks} == {
        "*": {"reason": "column_not_profiled"},
        "only_a": {"reason": "column_not_profiled"},
        "only_b": {"reason": "not_in_baseline"},
    }


@pytest.mark.parametrize("use_policy_file", [False, True], ids=["flag", "policy-file"])
def test_fingerprint_rule_entrypoint(tmp_path, use_policy_file):
    baseline = tmp_path / "baseline.json"
    dp.profile({"v": [1, 2]}).save(baseline)
    source = tmp_path / "today.csv"
    source.write_bytes(b"v\n1\n3\n")
    policy = tmp_path / "policy.json"
    policy.write_text(json.dumps({"forbid_value_changes": ["v"]}), encoding="utf-8")
    option = ["--policy", str(policy)] if use_policy_file else ["--forbid-value-change", "v"]
    args = [str(source), "--baseline", str(baseline), *option]
    assert entrypoint.main(args) == 1
    source.write_bytes(b"v\n2\n1\n")
    assert entrypoint.main(args) == 0
