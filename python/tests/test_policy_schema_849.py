"""Contract tests for docs/schema/quality-policy.v1.schema.json (#849)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import dataprof as dp
import dataprof.check.__main__ as _check_main
import jsonschema
import pytest
from dataprof._dataprof import finding_codes
from dataprof._gate import _Policy
from dataprof._report_schema import _DATA_TYPES, _QUALITY_DIMENSIONS

_POLICY_DEFAULTS: dict[str, Any] = getattr(_check_main, "_POLICY_DEFAULTS")
_policy: Any = getattr(_check_main, "_policy")

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = REPO_ROOT / "docs/schema/quality-policy.v1.schema.json"


@pytest.fixture(scope="module")
def schema() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    jsonschema.Draft202012Validator.check_schema(document)
    return document


@pytest.fixture(scope="module")
def validator(schema: dict[str, Any]) -> Any:
    return jsonschema.Draft202012Validator(schema)


@pytest.fixture(scope="module")
def baseline_delta() -> Any:
    report = dp.profile({"id": [1, 2], "d": ["2026-01-01", "2026-01-02"]})
    return report._delta_input()


def _entrypoint_accepts(tmp_path: Path, document: Any, baseline_delta: Any) -> bool:
    """Run the same policy parsing and validation path as ``python -m dataprof.check --policy``."""
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(json.dumps(document), encoding="utf-8")
    args = argparse.Namespace(
        policy=policy_path,
        unique_key=None,
        **{key: None for key in _POLICY_DEFAULTS},
    )
    try:
        loaded = _policy(args)
        loaded.pop("promote", None)
        _Policy(**loaded, baseline=baseline_delta)
    except (OSError, ValueError, RuntimeError):
        return False
    return True


def test_schema_properties_equal_policy_defaults(schema: dict[str, Any]) -> None:
    assert set(schema["properties"]) == set(_POLICY_DEFAULTS)
    assert schema["additionalProperties"] is False
    assert schema["$defs"]["GroupRules"]["additionalProperties"] is False
    every_rule = dict(VALID_FIXTURES)["every_group_rule"]["groups"]
    assert set(schema["$defs"]["GroupRules"]["properties"]) == set(every_rule)


def test_schema_enums_equal_runtime_vocabularies(schema: dict[str, Any]) -> None:
    # tests/it/policy_document.rs holds the scope and clock enums to the loader.
    defs = schema["$defs"]
    assert defs["QualityDimension"]["enum"] == list(_QUALITY_DIMENSIONS)
    assert defs["FindingCode"]["enum"] == list(finding_codes())
    assert defs["DataType"]["enum"] == list(_DATA_TYPES)


def test_schema_description_documents_runtime_only_rules(schema: dict[str, Any]) -> None:
    description = schema["description"]
    for phrase in (
        "at least one",
        "--baseline",
        "min_value",
        "max_value",
        "promote",
        "duplicate",
        "$schema",
    ):
        assert phrase in description


VALID_FIXTURES: list[tuple[str, Any]] = [
    (
        "every_group_rule",
        {
            "groups": {
                "min_rows": 10,
                "max_null_percentage": {"*": 10},
                "max_null_count": 5,
                "max_invalid_percentage": {"amount": 2.5},
                "max_invalid_count": {"amount": 0},
                "unique_columns": ["id"],
                "max_date_age": {"d": 7},
                "max_date_gap": {"d": 1},
                "min_value": {"amount": 0},
                "max_value": {"amount": 10.5},
                "column_types": {"id": "integer"},
                "allowed_values": {"status": ["a", 1, True]},
                "max_null_percentage_increase": 1,
                "max_null_count_increase": {"*": 1},
                "max_distinct_drop": 10,
                "max_mean_change": {"amount": 200},
                "max_row_count_drop": 10,
                "max_row_count_growth": 200,
                "forbid_value_changes": ["id"],
                "forbid_new_values": ["status"],
                "forbid_date_regression": ["d"],
                "require": ["EMEA", 1, True, None],
                "exclude": ["2019"],
                "overrides": [{"group": "west", "max_date_age": {"d": 21}}],
                "forbid_removed": True,
            }
        },
    ),
    ("group_rules_left_out", {"min_rows": 1, "groups": None}),
    (
        "group_list_left_out",
        {
            "min_rows": 1,
            "groups": {"require": None, "exclude": None, "overrides": None, "min_rows": None},
        },
    ),
    (
        "all_absolute_rules_and_wildcards",
        {
            "min_rows": 1,
            "min_quality_score": 85.5,
            "min_dimension_scores": {"completeness": 90, "timeliness": 0, "precision": 100},
            "max_null_percentage": {"*": 10, "id": 0},
            "max_null_count": {"*": 5, "id": 0},
            "max_invalid_percentage": {"amount": 2.5},
            "max_invalid_count": {"amount": 0},
            "max_duplicate_rows": 0,
            "unique_columns": ["id", ["country", "year"]],
            "max_date_age": {"published_at": 7},
            "max_date_gap": {"published_at": 1},
            "min_value": {"amount": -100.5},
            "max_value": {"amount": 1000},
            "column_types": {"id": "integer", "amount": "float"},
            "allowed_values": {"status": ["active", "closed", 1, 1.0, True]},
            "require_metrics": ["quality", "completeness", "validity"],
            "require_columns": ["id", "amount"],
            "exact_columns": ["id", "amount"],
            "forbid_findings": ["all_null", "locale_numbers", "unterminated_quote"],
            "scope": "observed",
        },
    ),
    (
        "scalar_null_and_distinct_thresholds",
        {
            "max_null_percentage": 5,
            "max_null_count": 2,
            "max_null_percentage_increase": 1.5,
            "max_null_count_increase": 0,
            "max_distinct_drop": 10,
            "scope": "full_source",
        },
    ),
    (
        "all_baseline_rules_and_checkpoint_options",
        {
            "max_quality_score_drop": 5,
            "max_dimension_score_drops": {"completeness": 2.5},
            "max_null_percentage_increase": {"*": 5, "id": 0},
            "max_null_count_increase": {"*": 10, "id": 0},
            "forbid_value_changes": ["id"],
            "forbid_new_values": ["supplier"],
            "forbid_date_format_changes": ["published_at"],
            "forbid_date_regression": ["published_at"],
            "max_date_lag_increase": {"published_at": 2},
            "max_unchanged_days": 35,
            "max_distinct_drop": {"*": 25, "id": 0},
            "max_mean_change": {"amount": 250.5},
            "max_row_count_drop": 10,
            "max_row_count_growth": 250.5,
            "forbid_removed_columns": True,
            "forbid_added_columns": True,
            "timeliness_clock": "rolling",
            "allow_missing_baseline": True,
            "promote": "accepted.json",
        },
    ),
    (
        "integer_upper_bounds",
        {
            "min_rows": (1 << 64) - 1,
            "max_null_count": (1 << 64) - 1,
            "max_duplicate_rows": 0,
            "max_date_age": {"d": (1 << 32) - 1},
            "max_date_gap": {"d": 0},
        },
    ),
    (
        "explicit_null_optional_keys",
        {
            "min_rows": 1,
            "min_quality_score": None,
            "min_dimension_scores": None,
            "max_null_percentage": None,
            "max_null_count": None,
            "max_invalid_percentage": None,
            "max_invalid_count": None,
            "max_duplicate_rows": None,
            "unique_columns": None,
            "max_date_age": None,
            "max_date_gap": None,
            "min_value": None,
            "max_value": None,
            "column_types": None,
            "allowed_values": None,
            "require_metrics": None,
            "require_columns": None,
            "exact_columns": None,
            "max_quality_score_drop": None,
            "max_dimension_score_drops": None,
            "max_null_percentage_increase": None,
            "max_null_count_increase": None,
            "forbid_value_changes": None,
            "forbid_new_values": None,
            "forbid_date_format_changes": None,
            "forbid_date_regression": None,
            "max_date_lag_increase": None,
            "max_unchanged_days": None,
            "max_distinct_drop": None,
            "max_mean_change": None,
            "max_row_count_drop": None,
            "max_row_count_growth": None,
            "forbid_findings": None,
            "promote": None,
        },
    ),
]


@pytest.mark.parametrize(("name", "document"), VALID_FIXTURES, ids=[f[0] for f in VALID_FIXTURES])
def test_valid_policy_fixtures_agree_with_entrypoint(
    name: str,
    document: Any,
    validator: Any,
    tmp_path: Path,
    baseline_delta: Any,
) -> None:
    errors = list(validator.iter_errors(document))
    assert not errors, f"{name}: {[e.message for e in errors]}"
    assert _entrypoint_accepts(tmp_path, document, baseline_delta) is True


INVALID_FIXTURES: list[tuple[str, Any]] = [
    ("groups_table_rule", {"groups": {"min_quality_score": 90}}),
    ("groups_unknown_rule", {"groups": {"min_row": 1}}),
    ("groups_key_group", {"groups": {"unique_columns": [["a", "b"]]}}),
    ("groups_nested", {"groups": {"groups": {"min_rows": 1}}}),
    ("groups_list", {"groups": ["EMEA"]}),
    ("groups_bad_inner_value", {"groups": {"min_rows": -1}}),
    ("groups_require_string", {"groups": {"require": "EMEA"}}),
    ("groups_require_nested", {"groups": {"require": [["EMEA"]]}}),
    ("groups_exclude_empty", {"groups": {"min_rows": 1, "exclude": []}}),
    ("groups_exclude_string", {"groups": {"min_rows": 1, "exclude": "2019"}}),
    ("groups_exclude_nested", {"groups": {"min_rows": 1, "exclude": [["2019"]]}}),
    ("groups_overrides_not_list", {"groups": {"overrides": {"group": "west", "min_rows": 1}}}),
    ("groups_overrides_nested", {"groups": {"overrides": [[{"group": "west", "min_rows": 1}]]}}),
    ("groups_overrides_no_group", {"groups": {"overrides": [{"min_rows": 1}]}}),
    ("groups_overrides_no_rule", {"groups": {"overrides": [{"group": "west"}]}}),
    (
        "groups_overrides_unknown_rule",
        {"groups": {"overrides": [{"group": "west", "min_row": 1}]}},
    ),
    (
        "groups_overrides_table_rule",
        {"groups": {"overrides": [{"group": "west", "min_quality_score": 90}]}},
    ),
    (
        "groups_overrides_list_rule",
        {"groups": {"overrides": [{"group": "west", "require": ["east"]}]}},
    ),
    (
        "groups_overrides_key_group",
        {"groups": {"overrides": [{"group": "west", "unique_columns": [["a", "b"]]}]}},
    ),
    ("groups_forbid_removed_null", {"min_rows": 1, "groups": {"forbid_removed": None}}),
    ("unknown_key", {"typo": 90}),
    (
        "dollar_schema_key_refused",
        {
            "$schema": "https://andreabozzo.github.io/dataprof/schema/quality-policy.v1.schema.json",
            "min_rows": 1,
        },
    ),
    ("dimension_typo_min", {"min_dimension_scores": {"completenesss": 90}}),
    ("dimension_typo_drop", {"max_dimension_score_drops": {"unknown": 5}}),
    ("require_metrics_unknown", {"require_metrics": ["unknown_dim"]}),
    ("percentage_over_100_quality", {"min_quality_score": 101}),
    ("percentage_negative_quality", {"min_quality_score": -0.1}),
    ("percentage_over_100_dimension", {"min_dimension_scores": {"completeness": 101}}),
    ("percentage_over_100_null_scalar", {"max_null_percentage": 101}),
    ("percentage_over_100_null_wildcard", {"max_null_percentage": {"*": 101}}),
    ("percentage_over_100_invalid", {"max_invalid_percentage": {"x": 101}}),
    ("percentage_over_100_quality_drop", {"max_quality_score_drop": 101}),
    ("percentage_negative_dimension_drop", {"max_dimension_score_drops": {"accuracy": -1}}),
    ("percentage_over_100_null_increase", {"max_null_percentage_increase": 101}),
    ("percentage_over_100_distinct_drop", {"max_distinct_drop": {"*": 101}}),
    ("negative_mean_change", {"max_mean_change": {"amount": -1}}),
    ("wildcard_mean_change", {"max_mean_change": {"*": 10}}),
    ("bare_mean_change", {"max_mean_change": 10}),
    ("percentage_over_100_row_drop", {"max_row_count_drop": 101}),
    ("negative_row_growth", {"max_row_count_growth": -1}),
    ("negative_min_rows", {"min_rows": -1}),
    ("overflow_min_rows", {"min_rows": 1 << 64}),
    ("negative_duplicate_rows", {"max_duplicate_rows": -1}),
    ("negative_null_count", {"max_null_count": -1}),
    ("overflow_null_count_wildcard", {"max_null_count": {"*": 1 << 64}}),
    ("negative_invalid_count", {"max_invalid_count": {"x": -1}}),
    ("negative_null_count_increase", {"max_null_count_increase": -1}),
    ("negative_date_age", {"max_date_age": {"d": -1}}),
    ("overflow_date_age", {"max_date_age": {"d": 1 << 32}}),
    ("negative_date_gap", {"max_date_gap": {"d": -1}}),
    ("overflow_date_lag_increase", {"max_date_lag_increase": {"d": 1 << 32}}),
    ("negative_unchanged_days", {"max_unchanged_days": -1}),
    ("overflow_unchanged_days", {"max_unchanged_days": 1 << 32}),
    ("wrong_type_map_unchanged_days", {"max_unchanged_days": {"*": 3}}),
    ("bad_scope", {"scope": "unknown", "min_rows": 1}),
    ("null_scope", {"scope": None, "min_rows": 1}),
    ("bad_timeliness_clock", {"timeliness_clock": "utc", "min_rows": 1}),
    ("null_timeliness_clock", {"timeliness_clock": None, "min_rows": 1}),
    ("bad_column_type", {"column_types": {"id": "bigint"}}),
    ("bad_finding_code", {"forbid_findings": ["not_a_finding"]}),
    ("wildcard_max_invalid_percentage", {"max_invalid_percentage": {"*": 5}}),
    ("wildcard_max_invalid_count", {"max_invalid_count": {"*": 5}}),
    ("wildcard_max_date_age", {"max_date_age": {"*": 3}}),
    ("wildcard_max_date_gap", {"max_date_gap": {"*": 1}}),
    ("wildcard_min_value", {"min_value": {"*": 0}}),
    ("wildcard_max_value", {"max_value": {"*": 10}}),
    ("wildcard_column_types", {"column_types": {"*": "integer"}}),
    ("wildcard_max_date_lag_increase", {"max_date_lag_increase": {"*": 1}}),
    ("wrong_type_quoted_percentage", {"min_quality_score": "90"}),
    ("wrong_type_bool_percentage", {"min_quality_score": True}),
    ("wrong_type_bool_count", {"min_rows": True}),
    ("wrong_type_float_count", {"min_rows": 1.5}),
    ("wrong_type_quoted_map_percentage", {"max_null_percentage": {"*": "20"}}),
    ("wrong_type_scalar_invalid_percentage", {"max_invalid_percentage": 5}),
    ("wrong_type_scalar_invalid_count", {"max_invalid_count": 5}),
    ("wrong_type_scalar_date_age", {"max_date_age": 3}),
    ("wrong_type_scalar_min_value", {"min_value": 0}),
    ("wrong_type_quoted_min_value", {"min_value": {"x": "0"}}),
    ("wrong_type_bool_value_bound", {"min_value": {"x": False}}),
    ("wrong_type_column_types", {"column_types": "integer"}),
    ("wrong_type_dimension_list", {"min_dimension_scores": []}),
    ("wrong_type_require_metrics_str", {"require_metrics": "quality"}),
    ("wrong_type_require_columns_str", {"require_columns": "id"}),
    ("wrong_type_exact_columns_str", {"exact_columns": "id"}),
    ("empty_exact_columns", {"exact_columns": []}),
    ("empty_exact_columns_with_min_rows", {"exact_columns": [], "min_rows": 1}),
    ("groups_exact_columns", {"groups": {"exact_columns": ["id"]}}),
    ("wrong_type_forbid_value_changes_str", {"forbid_value_changes": "id"}),
    ("wrong_type_forbid_date_format_changes_str", {"forbid_date_format_changes": "d"}),
    ("wrong_type_forbid_date_regression_str", {"forbid_date_regression": "d"}),
    ("wrong_type_forbid_findings_str", {"forbid_findings": "all_null"}),
    ("wrong_type_forbid_removed_columns", {"forbid_removed_columns": "yes", "min_rows": 1}),
    ("null_forbid_added_columns", {"forbid_added_columns": None, "min_rows": 1}),
    ("wrong_type_allow_missing_baseline", {"allow_missing_baseline": "yes", "min_rows": 1}),
    ("null_allow_missing_baseline", {"allow_missing_baseline": None, "min_rows": 1}),
    ("empty_promote_string", {"promote": "", "min_rows": 1}),
    ("wrong_type_promote_int", {"promote": 123, "min_rows": 1}),
    ("wrong_type_unique_columns_str", {"unique_columns": "id"}),
    ("empty_unique_key_group", {"unique_columns": [[]]}),
    ("duplicate_in_unique_key_group", {"unique_columns": [["a", "a"]]}),
    ("non_string_in_unique_key_group", {"unique_columns": [[1]]}),
    ("non_object_root", ["min_rows"]),
]


@pytest.mark.parametrize(
    ("name", "document"), INVALID_FIXTURES, ids=[f[0] for f in INVALID_FIXTURES]
)
def test_invalid_policy_fixtures_agree_with_entrypoint(
    name: str,
    document: Any,
    validator: Any,
    tmp_path: Path,
    baseline_delta: Any,
) -> None:
    assert not validator.is_valid(document), f"{name}: schema unexpectedly accepted {document!r}"
    assert _entrypoint_accepts(tmp_path, document, baseline_delta) is False, (
        f"{name}: entrypoint unexpectedly accepted {document!r}"
    )
