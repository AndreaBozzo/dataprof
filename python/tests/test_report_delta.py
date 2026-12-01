"""ProfileReport.compare() returns the Rust report delta (#713).

`tests/it/report_delta.rs` is the Rust twin. Here the extra routes are the
Python ones: a report loaded from a flat `to_dict()` summary, including a
summary written by 0.11, compares through the same delta as a profiled one.
"""

import json
from pathlib import Path

import dataprof as dp
import pytest

FIXTURES = Path(__file__).parents[2] / "tests/fixtures"
CLEAN = {"id": [1, 2, 3, 4], "amount": [10, 20, 30, 40]}
WITH_NULLS = {"id": [1, 2, 3, 4], "amount": [10, None, None, 40]}
SCORE_KEYS = {"a", "b", "abs", "rel_pct", "evidence"}


def _flat(report: dp.ProfileReport) -> dp.ProfileReport:
    return dp.ProfileReport.from_dict(report.to_dict())


def test_the_shape_is_the_frozen_contract():
    delta = dp.profile(WITH_NULLS).compare(dp.profile(CLEAN))
    assert list(delta) == [
        "quality_score",
        "dimensions",
        "columns",
        "metric_semantics",
        "configuration",
        "schema",
        "reports",
    ]
    assert set(delta["quality_score"]) == SCORE_KEYS
    assert list(delta["dimensions"]) == [
        "completeness",
        "consistency",
        "uniqueness",
        "accuracy",
        "timeliness",
        "validity",
        "precision",
    ]
    for change in delta["dimensions"].values():
        assert set(change) == SCORE_KEYS
        assert set(change["evidence"]) == {"a", "b"}
    amount = delta["columns"]["amount"]
    assert {k: v for k, v in amount.items() if k != "statistics"} == {
        "null_pct_a": 50.0,
        "null_pct_b": 0.0,
        "null_pct_delta": -50.0,
        "data_type_a": "integer",
        "data_type_b": "integer",
        "native_type_a": None,
        "native_type_b": None,
        "fingerprint_changed": True,
    }
    assert list(amount["statistics"]) == [
        "null_count",
        "unique_count",
        "min",
        "max",
        "mean",
        "std_dev",
    ]
    assert set(delta["metric_semantics"]) == {"a", "b", "comparable"}
    assert list(delta["configuration"]) == [
        "score_weights",
        "semantic_hints",
        "pattern_locale",
        "timeliness_clock",
        "columns",
        "metric_packs",
        "temporal_pairs",
        "duplicate_rows_exact_limit",
    ]
    for setting in delta["configuration"].values():
        assert set(setting) == {"a", "b", "same"}
    assert set(delta["configuration"]["semantic_hints"]["a"]) == {
        "positive_columns",
        "identifier_columns",
        "temporal_columns",
        "temporal_pair_columns",
    }
    assert set(delta["schema"]) == {"added", "removed", "common"}
    assert set(delta["reports"]) == {"a", "b", "same_build"}
    for side in (delta["reports"]["a"], delta["reports"]["b"]):
        assert set(side) == {
            "id",
            "timestamp",
            "source",
            "rows_processed",
            "evidence",
            "generator",
            "source_identity",
        }


def test_every_change_is_b_minus_a():
    delta = dp.profile(WITH_NULLS).compare(dp.profile(CLEAN))
    completeness = delta["dimensions"]["completeness"]
    assert completeness["b"] > completeness["a"]
    assert completeness["abs"] == round(completeness["b"] - completeness["a"], 2)
    assert completeness["abs"] > 0
    assert delta["columns"]["amount"]["null_pct_delta"] < 0


def test_a_flat_summary_compares_like_the_report_it_came_from():
    a, b = dp.profile(WITH_NULLS), dp.profile(CLEAN)
    native = a.compare(b)
    flat = _flat(a).compare(_flat(b))
    mixed = _flat(a).compare(b)

    assert native["reports"]["a"]["id"] == json.loads(a.to_json())["id"]
    for delta in (flat, mixed):
        assert delta["reports"]["a"]["id"] is None
        assert delta["reports"]["a"]["timestamp"] is None
    masked = json.loads(json.dumps(native))
    for side in ("a", "b"):
        masked["reports"][side]["id"] = None
        masked["reports"][side]["timestamp"] = None
    assert flat == masked
    masked["reports"]["b"] = native["reports"]["b"]
    assert mixed == masked


def test_identity_accessors_match_delta_for_native_reloaded_and_flat(tmp_path: Path):
    report = dp.profile(CLEAN)
    canonical = json.loads(report.to_json())
    assert report.id == canonical["id"]
    assert report.timestamp == canonical["timestamp"]

    saved = tmp_path / "identity.json"
    report.save(saved)
    restored = [
        report,
        dp.ProfileReport.from_json(report.to_json()),
        dp.ProfileReport.load(saved),
        _flat(report),
    ]
    for candidate in restored:
        delta = candidate.compare(candidate)
        expected_id = None if candidate is restored[-1] else canonical["id"]
        expected_timestamp = None if candidate is restored[-1] else canonical["timestamp"]
        assert candidate.id == expected_id
        assert candidate.timestamp == expected_timestamp
        for side in ("a", "b"):
            assert delta["reports"][side]["id"] == candidate.id
            assert delta["reports"][side]["timestamp"] == candidate.timestamp

    # These are properties, not mutable aliases for persisted document fields.
    with pytest.raises(AttributeError):
        setattr(report, "id", "forged")
    with pytest.raises(AttributeError):
        setattr(report, "timestamp", "2020-01-01T00:00:00Z")


def test_a_0_11_baseline_reads_as_unrecorded(tmp_path: Path):
    text = (FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text(encoding="utf-8")
    baseline = dp.ProfileReport.from_dict(json.loads(text))
    path = tmp_path / "cities.csv"
    path.write_text("city\n東京\nZürich\nOslo\n\n", encoding="utf-8")
    current = dp.profile(str(path))
    delta = baseline.compare(current)

    assert delta["metric_semantics"]["comparable"] is None
    # 0.11 did not record which quality components were sampled.
    assert delta["quality_score"]["evidence"]["a"] == {
        "coverage": "incomplete",
        "reason": "coverage_unrecorded",
    }
    assert delta["quality_score"]["evidence"]["b"] == {"coverage": "complete"}
    assert delta["reports"]["a"]["evidence"] == {"coverage": "complete"}


def test_a_truncated_side_says_so(tmp_path: Path):
    path = tmp_path / "rows.csv"
    path.write_text("id,amount\n" + "".join(f"{i},{i * 2}\n" for i in range(200)))
    exact = dp.profile(str(path))
    truncated = dp.profile(str(path), max_rows=50)
    delta = exact.compare(truncated)

    truncated_evidence = {"coverage": "incomplete", "reason": "truncated"}
    assert delta["reports"]["a"]["evidence"] == {"coverage": "complete"}
    assert delta["reports"]["b"]["evidence"] == truncated_evidence
    assert delta["reports"]["b"]["rows_processed"] == 50
    assert delta["quality_score"]["evidence"]["b"] == truncated_evidence
    for change in delta["dimensions"].values():
        assert change["evidence"]["b"] == truncated_evidence


def test_nothing_assessed_invents_no_number():
    empty = dp.profile({"id": [], "amount": []})
    for delta in (empty.compare(dp.profile(CLEAN)), empty.compare(empty)):
        assert delta["quality_score"]["abs"] is None
        assert delta["quality_score"]["rel_pct"] is None
        assert all(change["abs"] is None for change in delta["dimensions"].values())
        assert all(change["null_pct_delta"] is None for change in delta["columns"].values())


def test_a_summary_that_records_only_its_row_count_still_compares():
    """The oldest accepted flat summary records `rows_processed` and nothing
    else about its scan, so its coverage is unrecorded, never complete."""
    legacy = dp.ProfileReport.from_dict(
        {"source": "old.csv", "columns": [], "execution": {"rows_processed": 5}}
    )
    unrecorded = {"coverage": "incomplete", "reason": "coverage_unrecorded"}
    for delta in (legacy.compare(legacy), legacy.compare(dp.profile(CLEAN))):
        assert delta["reports"]["a"]["rows_processed"] == 5
        assert delta["reports"]["a"]["evidence"] == unrecorded
        assert delta["quality_score"]["abs"] is None


def test_a_repeated_column_name_reads_its_first_profile_as_check_does():
    report = dp.profile(CLEAN)
    document = json.loads(report.to_json())
    first, second = dict(document["column_profiles"][1]), dict(document["column_profiles"][1])
    first["null_count"] = 0
    second["null_count"] = second["total_count"]
    document["column_profiles"] = [document["column_profiles"][0], first, second]
    rebuilt = dp.ProfileReport.from_dict(document)

    delta = rebuilt.compare(rebuilt)
    assert delta["schema"]["common"] == ["id", "amount"]
    assert delta["columns"]["amount"]["null_pct_a"] == 0.0
    observed = rebuilt.check(max_null_percentage={"amount": 50}).checks
    assert [c.observed for c in observed if c.column == "amount"] == [0.0]


def test_configuration_tells_a_setting_change_from_a_data_change():
    # The audit's example: unchanged data, one more hint, a lower score.
    data = {"v": [-3, -1, 2, 4]}
    plain = dp.profile(data)
    hinted = dp.profile(data, positive_columns=["v"])
    delta = plain.compare(hinted)

    assert delta["quality_score"]["abs"] < 0
    assert delta["metric_semantics"]["comparable"] is True
    hints = delta["configuration"]["semantic_hints"]
    assert hints["same"] is False
    assert hints["a"]["positive_columns"] == []
    assert hints["b"]["positive_columns"] == ["v"]
    assert delta["configuration"]["score_weights"]["same"] is True


def test_a_repeated_temporal_column_is_the_same_effective_configuration():
    # A repetition counts once, including in binding/configuration evidence (#1004).
    data = {
        "old": ["2001-01-01", "2002-01-01", "2003-01-01", "2026-10-01"],
        "new": ["2026-10-01", "2026-10-02", "2026-10-03", "2099-01-01"],
    }
    once = dp.profile(data, temporal_columns=["old", "new"])
    twice = dp.profile(data, temporal_columns=["old", "old", "new"])
    hints = once.compare(twice)["configuration"]["semantic_hints"]

    assert hints["same"] is True
    assert hints["b"]["temporal_columns"] == ["new", "old"]
    assert once.to_dict()["quality"] == twice.to_dict()["quality"]


def test_a_0_11_baseline_leaves_its_weights_unrecorded():
    text = (FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text(encoding="utf-8")
    baseline = dp.ProfileReport.from_dict(json.loads(text))
    weights = baseline.compare(dp.profile(CLEAN))["configuration"]["score_weights"]

    # 0.11 summaries could drop custom weights, so absent is not the defaults.
    assert weights["a"] is None
    assert weights["same"] is None


def test_a_summary_from_before_0_10_leaves_its_hints_unrecorded():
    summary = dp.profile(CLEAN).to_dict()
    del summary["schema_version"]
    legacy = dp.ProfileReport.from_dict(summary)

    hints = legacy.compare(dp.profile(CLEAN))["configuration"]["semantic_hints"]

    assert hints["a"] is None
    assert hints["same"] is None


@pytest.mark.parametrize("other", ["before.csv", {"id": [1]}, None])
def test_compare_with_something_that_is_not_a_report_says_how_to_get_one(other):
    with pytest.raises(TypeError) as caught:
        dp.profile(CLEAN).compare(other)
    message = str(caught.value)
    assert message.startswith(f"other must be a dataprof ProfileReport, got {type(other).__name__}")
    assert "ProfileReport.load(path)" in message


def test_compare_where_one_side_has_a_key_and_the_other_does_not():
    # Repeated key with distinct rows: without a declared key, uniqueness rests
    # on duplicate_rows alone (100.0) and key_uniqueness is None; with the key
    # declared, key_uniqueness is 75.0 and uniqueness is 87.5.
    data = {"id": ["1", "1", "2", "3"], "name": ["a", "b", "c", "d"]}
    without_key = dp.profile(data)
    with_key = dp.profile(data, identifier_columns=["id"])

    assert without_key.to_dict()["quality"]["uniqueness"]["key_uniqueness"] is None
    assert with_key.to_dict()["quality"]["uniqueness"]["key_uniqueness"] == 75.0

    for left, right in (
        (without_key, with_key),
        (_flat(without_key), _flat(with_key)),
        (_flat(without_key), with_key),
    ):
        delta = left.compare(right)
        assert delta["dimensions"]["uniqueness"]["a"] == 100.0
        assert delta["dimensions"]["uniqueness"]["b"] == 87.5
        assert delta["dimensions"]["uniqueness"]["abs"] == -12.5
        assert delta["configuration"]["semantic_hints"]["same"] is False
        assert delta["configuration"]["semantic_hints"]["a"]["identifier_columns"] == []
        assert delta["configuration"]["semantic_hints"]["b"]["identifier_columns"] == ["id"]

    # When uniqueness is assessed only by the key (rows_checked == 0 on both
    # sides), the side without a key has no uniqueness score, so both change
    # fields must be absent.
    key_only_doc = json.loads(with_key.to_json())
    key_only_doc["quality"]["metrics"]["uniqueness"]["rows_checked"] = 0
    key_only_doc["quality"].pop("scores")
    no_key_doc = json.loads(without_key.to_json())
    no_key_doc["quality"]["metrics"]["uniqueness"]["rows_checked"] = 0
    no_key_doc["quality"].pop("scores")

    key_only = dp.ProfileReport.from_json(json.dumps(key_only_doc))
    no_key = dp.ProfileReport.from_json(json.dumps(no_key_doc))
    for left, right, expected_a, expected_b in (
        (no_key, key_only, None, 75.0),
        (key_only, no_key, 75.0, None),
    ):
        change = left.compare(right)["dimensions"]["uniqueness"]
        assert change["a"] == expected_a
        assert change["b"] == expected_b
        assert change["abs"] is None
        assert change["rel_pct"] is None
