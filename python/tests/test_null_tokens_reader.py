"""Readers, JSON Schema, comparability and gate guards for recorded
``metric_semantics.null_tokens`` vocabularies (#846, step 2).

``tests/it/null_tokens_reader.rs`` is the Rust twin.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
from pathlib import Path
from typing import Any

import dataprof as dp
import pytest
from jsonschema import Draft202012Validator

SCHEMA_PATH = Path(__file__).parents[2] / "docs/schema/profile-report.v1.schema.json"


def _validator() -> Any:
    return Draft202012Validator(json.loads(SCHEMA_PATH.read_text(encoding="utf-8")))


def _common_markers_object() -> dict[str, Any]:
    return {
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": [],
    }


def _add_nd_and_sentinel() -> dict[str, Any]:
    return {
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "ND", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2"],
    }


def _replace_empty() -> dict[str, Any]:
    return {
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": [],
        "ascii_insensitive": [],
        "numeric_rule": "decimal_value_v1",
        "numbers": [],
    }


def _override_rule_add_sentinel() -> dict[str, Any]:
    return {
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "ND", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2"],
    }


def _with_null_tokens(
    report: dp.ProfileReport, value: Any, *, form: str, present: bool = True
) -> dp.ProfileReport:
    doc = report.to_dict() if form == "flat" else json.loads(report.to_json())
    semantics = doc["metric_semantics"]
    if present:
        semantics["null_tokens"] = copy.deepcopy(value)
    else:
        semantics.pop("null_tokens", None)
    if form == "flat":
        return dp.ProfileReport.from_dict(doc)
    return dp.ProfileReport.from_json(json.dumps(doc))


def _all_pairings(
    a_canonical: dp.ProfileReport, b_canonical: dp.ProfileReport
) -> list[tuple[str, dict[str, Any]]]:
    a_flat = dp.ProfileReport.from_dict(a_canonical.to_dict())
    b_flat = dp.ProfileReport.from_dict(b_canonical.to_dict())
    return [
        ("report/report", a_canonical.compare(b_canonical)),
        ("summary/summary", a_flat.compare(b_flat)),
        ("report/summary", a_canonical.compare(b_flat)),
        ("summary/report", a_flat.compare(b_canonical)),
    ]


def test_python_readers_accept_roundtrip_and_return_fresh_collections():
    validator = _validator()
    base = dp.profile({"a": [1, 2, 3], "b": [10, 20, 30]})

    per_column = _common_markers_object()
    per_column["columns"] = {
        "b": _override_rule_add_sentinel(),
        "z_col": {
            "typed": "source_null_missing_or_nan",
            "trim": "rust_whitespace",
            "exact": [],
            "ascii_insensitive": [],
            "numeric_rule": "decimal_value_v1",
            "numbers": [],
        },
    }

    cases: list[tuple[str, Any]] = [
        ("common_markers string", "common_markers"),
        ("common_markers object", _common_markers_object()),
        ("replace empty", _replace_empty()),
        ("add ND and -2e2", _add_nd_and_sentinel()),
        ("per-column overrides", per_column),
    ]

    for label, value in cases:
        for form in ("canonical", "flat"):
            doc = base.to_dict() if form == "flat" else json.loads(base.to_json())
            doc["metric_semantics"]["null_tokens"] = copy.deepcopy(value)
            doc["metric_semantics"]["future_additive_definition"] = "v1"
            validator.validate(doc)

            loaded = (
                dp.ProfileReport.from_dict(doc)
                if form == "flat"
                else dp.ProfileReport.from_json(json.dumps(doc))
            )
            semantics = loaded.metric_semantics
            assert semantics is not None, f"{label}/{form}"
            assert "future_additive_definition" not in semantics
            assert semantics["null_tokens"] == value, f"{label}/{form}"

            # Mutating the returned dict/lists must never mutate the report's backing state.
            if isinstance(semantics["null_tokens"], dict):
                semantics["null_tokens"]["exact"].append("MUTATED")
                if "columns" in semantics["null_tokens"]:
                    semantics["null_tokens"]["columns"]["b"]["numbers"].append("999")
                fresh = loaded.metric_semantics
                assert fresh is not None
                assert fresh["null_tokens"] == value, f"{label}/{form}: accessor leaked mutation"

            # Flat stays flat; canonical stays canonical.
            re_dict = loaded.to_dict()
            re_json = json.loads(loaded.to_json())
            assert re_dict["metric_semantics"]["null_tokens"] == value
            assert re_json["metric_semantics"]["null_tokens"] == value
            if form == "flat":
                assert "columns" in re_json and "column_profiles" not in re_json
            else:
                assert "column_profiles" in re_json and "columns" not in re_json

    # Omitted null_tokens and omitted metric_semantics stay absent on reload/resave.
    for form in ("canonical", "flat"):
        doc = base.to_dict() if form == "flat" else json.loads(base.to_json())
        del doc["metric_semantics"]["null_tokens"]
        loaded = (
            dp.ProfileReport.from_dict(doc)
            if form == "flat"
            else dp.ProfileReport.from_json(json.dumps(doc))
        )
        assert loaded.metric_semantics is not None
        assert "null_tokens" not in loaded.metric_semantics
        assert "null_tokens" not in loaded.to_dict()["metric_semantics"]
        assert "null_tokens" not in json.loads(loaded.to_json())["metric_semantics"]

        no_sem = base.to_dict() if form == "flat" else json.loads(base.to_json())
        del no_sem["metric_semantics"]
        loaded_no_sem = (
            dp.ProfileReport.from_dict(no_sem)
            if form == "flat"
            else dp.ProfileReport.from_json(json.dumps(no_sem))
        )
        assert loaded_no_sem.metric_semantics is None
        assert "metric_semantics" not in loaded_no_sem.to_dict()
        assert "metric_semantics" not in json.loads(loaded_no_sem.to_json())


def _malformed_cases() -> list[tuple[str, Any, bool]]:
    """Return (label, bad_value, schema_must_reject)."""
    cases: list[tuple[str, Any, bool]] = [
        ("explicit null", None, True),
        ("unknown string", "empty_null_nan", True),
        ("custom string", "custom", True),
        ("integer", 1, True),
        ("array", ["NA"], True),
        ("bool", True, True),
    ]
    for bad_version, schema_reject in (
        (0, True),
        (2, True),
        ("1", True),
        (1.5, True),
        (1.0, False),
        (True, True),
        (None, True),
    ):
        obj = _common_markers_object()
        obj["version"] = bad_version
        cases.append((f"version={bad_version!r}", obj, schema_reject))
    for missing in (
        "version",
        "typed",
        "trim",
        "exact",
        "ascii_insensitive",
        "numeric_rule",
        "numbers",
    ):
        obj = _common_markers_object()
        del obj[missing]
        cases.append((f"missing {missing}", obj, True))
    for field, bad_val, schema_reject in (
        ("typed", "typed_only", True),
        ("trim", "ascii_only", True),
        ("numeric_rule", "f64_v1", True),
        ("exact", "NA", True),
        ("exact", [1], True),
        ("exact", [None], True),
        ("exact", ["ND", "ND"], True),
        ("exact", [" NA"], False),
        ("exact", ["NA "], False),
        ("exact", [" "], False),
        ("exact", ["-200"], False),
        ("exact", ["-2e2"], False),
        ("exact", ["0"], False),
        ("exact", ["NULL"], False),
        ("exact", ["null"], False),
        ("ascii_insensitive", "null", True),
        ("ascii_insensitive", ["null", "null"], True),
        ("ascii_insensitive", ["NULL"], False),
        ("ascii_insensitive", ["NaN"], False),
        ("ascii_insensitive", [""], False),
        ("ascii_insensitive", ["-"], False),
        ("ascii_insensitive", ["1e2"], False),
        ("ascii_insensitive", [" null"], False),
        ("numbers", [-200], True),
        ("numbers", ["-2e2", "-2e2"], True),
        ("numbers", ["-200"], False),
        ("numbers", ["-200.0"], False),
        ("numbers", ["-2E2"], False),
        ("numbers", ["-2e+2"], False),
        ("numbers", ["-2e02"], False),
        ("numbers", ["-0"], False),
        ("numbers", ["+0"], False),
        ("numbers", ["0.0"], False),
        ("numbers", ["0e0"], False),
        ("numbers", ["-999e0"], False),
        ("numbers", ["+999"], False),
        ("numbers", ["1.5"], False),
        ("numbers", ["001"], False),
        ("numbers", ["nan"], False),
        ("numbers", ["inf"], False),
        ("numbers", [""], False),
        ("numbers", [" -2e2 "], False),
        ("columns", {}, True),
        ("columns", None, True),
        ("columns", [], True),
    ):
        obj = _common_markers_object()
        obj[field] = bad_val
        cases.append((f"{field}={bad_val!r}", obj, schema_reject))

    extra = _common_markers_object()
    extra["unknown_rule"] = True
    cases.append(("unknown top-level member", extra, False))

    equal_col = _common_markers_object()
    default_rule = _common_markers_object()
    del default_rule["version"]
    equal_col["columns"] = {"b": default_rule}
    cases.append(("column equal to default", equal_col, False))

    col_with_version = _common_markers_object()
    bad_col = _override_rule_add_sentinel()
    bad_col["version"] = 1
    col_with_version["columns"] = {"b": bad_col}
    cases.append(("column with version", col_with_version, False))

    col_missing = _common_markers_object()
    missing_rule = _override_rule_add_sentinel()
    del missing_rule["numbers"]
    col_missing["columns"] = {"b": missing_rule}
    cases.append(("column missing numbers", col_missing, True))

    return cases


def test_python_readers_and_schema_reject_malformed_null_tokens():
    validator = _validator()
    base = dp.profile({"a": [1, 2], "b": [10, 20]})
    base_summary = base.to_dict()
    base_canonical = json.loads(base.to_json())

    for label, value, schema_reject in _malformed_cases():
        summary = copy.deepcopy(base_summary)
        summary["metric_semantics"]["null_tokens"] = copy.deepcopy(value)
        canonical = copy.deepcopy(base_canonical)
        canonical["metric_semantics"]["null_tokens"] = copy.deepcopy(value)

        if schema_reject:
            assert not validator.is_valid(summary), f"schema should reject flat {label}"
            assert not validator.is_valid(canonical), f"schema should reject canonical {label}"

        with pytest.raises(ValueError, match="metric_semantics"):
            dp.ProfileReport.from_dict(summary)
        with pytest.raises(ValueError):
            dp.ProfileReport.from_json(json.dumps(canonical))

    # Python-only non-JSON shapes are rejected by from_dict() too.
    for py_bad in (
        {**_common_markers_object(), "exact": ("NA",)},
        {**_common_markers_object(), "columns": {1: _override_rule_add_sentinel()}},
    ):
        summary = copy.deepcopy(base_summary)
        summary["metric_semantics"]["null_tokens"] = py_bad
        with pytest.raises(ValueError, match="metric_semantics"):
            dp.ProfileReport.from_dict(summary)


def test_canonical_equal_definitions_written_differently_compare_equal():
    live = dp.profile({"a": [1, 2, 3], "b": [10, 20, 30]})
    as_object = _with_null_tokens(live, _common_markers_object(), form="canonical")

    custom_canonical = {
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "ND"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2", "-999"],
        "columns": {
            "a": {
                "typed": "source_null_missing_or_nan",
                "trim": "rust_whitespace",
                "exact": [],
                "ascii_insensitive": [],
                "numeric_rule": "decimal_value_v1",
                "numbers": [],
            },
            "b": {
                "typed": "source_null_missing_or_nan",
                "trim": "rust_whitespace",
                "exact": ["-"],
                "ascii_insensitive": [],
                "numeric_rule": "decimal_value_v1",
                "numbers": [],
            },
        },
    }
    custom_reordered = {
        "numbers": ["-999", "-2e2"],
        "numeric_rule": "decimal_value_v1",
        "ascii_insensitive": ["null", "nan"],
        "exact": ["ND", ""],
        "trim": "rust_whitespace",
        "typed": "source_null_missing_or_nan",
        "version": 1,
        "columns": {
            "b": copy.deepcopy(custom_canonical["columns"]["b"]),
            "a": copy.deepcopy(custom_canonical["columns"]["a"]),
        },
    }

    r1 = _with_null_tokens(live, custom_canonical, form="canonical")
    r2 = _with_null_tokens(live, custom_reordered, form="canonical")
    r2_flat = _with_null_tokens(live, custom_reordered, form="flat")
    assert r2.metric_semantics is not None
    assert r2_flat.metric_semantics is not None
    assert r2.metric_semantics["null_tokens"] == custom_canonical
    assert r2_flat.metric_semantics["null_tokens"] == custom_canonical
    assert list(r2_flat.metric_semantics["null_tokens"]["columns"].keys()) == ["a", "b"]

    for label, left, right in (
        ("string vs object default", live, as_object),
        ("reordered custom vs canonical custom", r1, r2),
    ):
        for form, delta in _all_pairings(left, right):
            assert delta["metric_semantics"]["comparable"] is True, f"{label}/{form}"
            assert delta["quality_score"]["abs"] == 0.0, f"{label}/{form}"
            for name, col in delta["columns"].items():
                assert col["null_pct_delta"] == 0.0, f"{label}/{form}/{name}"
                assert col["fingerprint_changed"] is False, f"{label}/{form}/{name}"
                for stat, change in col["statistics"].items():
                    assert change["delta"] is not None, f"{label}/{form}/{name}/{stat}"


def test_unequal_absent_and_partial_mismatch_comparison():
    base = dp.profile({"a": [1, 2, 3], "b": [10, 20, 30]})
    nxt = dp.profile({"a": [1, 2, 3, 4], "b": [10, 25, 40, 50]})

    custom_base = _with_null_tokens(base, _add_nd_and_sentinel(), form="canonical")
    missing_base = _with_null_tokens(base, None, form="canonical", present=False)

    # Unequal vocabularies suppress all dependent deltas while keeping raw side values & row counts.
    for form, delta in _all_pairings(custom_base, nxt):
        assert delta["metric_semantics"]["comparable"] is False, form
        assert delta["metric_semantics"]["a"]["null_tokens"] == _add_nd_and_sentinel()
        assert delta["metric_semantics"]["b"]["null_tokens"] == "common_markers"
        assert delta["quality_score"]["a"] is not None
        assert delta["quality_score"]["b"] is not None
        assert delta["quality_score"]["abs"] is None
        assert delta["quality_score"]["rel_pct"] is None
        assert all(d["abs"] is None for d in delta["dimensions"].values())
        assert delta["reports"]["a"]["rows_processed"] == 3
        assert delta["reports"]["b"]["rows_processed"] == 4
        for name, col in delta["columns"].items():
            assert col["null_pct_a"] is not None
            assert col["null_pct_b"] is not None
            assert col["null_pct_delta"] is None, f"{form}/{name}"
            assert col["fingerprint_changed"] is None, f"{form}/{name}"
            assert set(col["statistics"]) == {
                "null_count",
                "unique_count",
                "min",
                "max",
                "mean",
                "std_dev",
            }
            for stat, change in col["statistics"].items():
                assert change["a"] is not None
                assert change["b"] is not None
                assert change["delta"] is None, f"{form}/{name}/{stat}"
                assert change["rel_pct"] is None, f"{form}/{name}/{stat}"

    # Known mismatch beside an unrelated missing semantics field MUST be False, not None.
    partial_doc = json.loads(custom_base.to_json())
    del partial_doc["metric_semantics"]["text_length_unit"]
    partial = dp.ProfileReport.from_json(json.dumps(partial_doc))
    for form, delta in _all_pairings(partial, nxt):
        assert delta["metric_semantics"]["comparable"] is False, form

    # Absent null_tokens stays unknown (None) and suppresses affected deltas.
    for form, delta in _all_pairings(missing_base, nxt):
        assert delta["metric_semantics"]["comparable"] is None, form
        assert delta["quality_score"]["abs"] is None, form
        for col in delta["columns"].values():
            assert col["null_pct_delta"] is None
            assert col["fingerprint_changed"] is None
            assert all(ch["delta"] is None for ch in col["statistics"].values())


def test_per_column_override_and_gate_rules_and_lag_promotion():
    day1 = dt.date(2026, 6, 10)
    day2 = dt.date(2026, 6, 15)
    baseline = dp.profile(
        {
            "a": [1, 2, 3],
            "b": [10, 20, 30],
            "d1": ["2026-06-08", "2026-06-09", "2026-06-09"],
            "d2": ["2026-06-08", "2026-06-09", "2026-06-09"],
        },
        reference_date=day1,
    )
    current_raw = dp.profile(
        {
            "a": [1, 2, 3],
            "b": [10, 20, 30],
            "d1": ["2026-06-08", "2026-06-09", "2026-06-09"],
            "d2": ["2026-06-08", "2026-06-09", "2026-06-09"],
        },
        reference_date=day2,
    )

    # Override ONLY `b` and `d2` on baseline; `a` and `d1` keep `common_markers`.
    override_bd2 = _common_markers_object()
    override_bd2["columns"] = {
        "b": _override_rule_add_sentinel(),
        "d2": _override_rule_add_sentinel(),
    }
    baseline_override_canon = _with_null_tokens(baseline, override_bd2, form="canonical")
    baseline_override_flat = _with_null_tokens(baseline, override_bd2, form="flat")

    for form, base_side in (
        ("canonical", baseline_override_canon),
        ("flat", baseline_override_flat),
    ):
        delta = base_side.compare(current_raw)
        assert delta["metric_semantics"]["comparable"] is False, form
        assert delta["quality_score"]["abs"] is None, form
        assert delta["columns"]["a"]["null_pct_delta"] == 0.0, form
        assert delta["columns"]["a"]["fingerprint_changed"] is False, form
        assert delta["columns"]["a"]["statistics"]["mean"]["delta"] == 0.0, form
        assert delta["columns"]["b"]["null_pct_delta"] is None, form
        assert delta["columns"]["b"]["fingerprint_changed"] is None, form
        assert delta["columns"]["b"]["statistics"]["mean"]["delta"] is None, form

        gate = current_raw.check(
            baseline=base_side,
            max_quality_score_drop=0.0,
            max_dimension_score_drops={"completeness": 0.0},
            max_row_count_drop=0.0,
            max_null_percentage_increase={"a": 0.0, "b": 0.0},
            max_null_count_increase={"a": 0, "b": 0},
            max_distinct_drop={"a": 0.0, "b": 0.0},
            forbid_value_changes=["a", "b"],
            forbid_date_regression=["d1", "d2"],
            max_date_lag_increase={"d1": 10, "d2": 10},
        )
        assert gate.verdict == "inconclusive", form
        by_key = {(c.code, c.column): c for c in gate.checks}
        expected_reason = {"reason": "definition_not_comparable", "definition": "null_tokens"}

        assert by_key[("max_row_count_drop", None)].status == "passed"
        assert by_key[("max_null_percentage_increase", "a")].status == "passed"
        assert by_key[("max_null_count_increase", "a")].status == "passed"
        assert by_key[("max_distinct_drop", "a")].status == "passed"
        assert by_key[("forbid_value_changes", "a")].status == "passed"
        assert by_key[("forbid_date_regression", "d1")].status == "passed"

        assert by_key[("max_quality_score_drop", None)].reason == expected_reason
        assert by_key[("max_dimension_score_drop", None)].reason == expected_reason
        assert by_key[("max_null_percentage_increase", "b")].reason == expected_reason
        assert by_key[("max_null_count_increase", "b")].reason == expected_reason
        assert by_key[("max_distinct_drop", "b")].reason == expected_reason
        assert by_key[("forbid_value_changes", "b")].reason == expected_reason
        assert by_key[("forbid_date_regression", "d2")].reason == expected_reason

        if form == "canonical":
            assert by_key[("max_date_lag_increase", "d1")].status == "passed"
            assert by_key[("max_date_lag_increase", "d2")].reason == expected_reason
        else:
            assert by_key[("max_date_lag_increase", "d1")].reason == {"reason": "not_in_baseline"}
            assert by_key[("max_date_lag_increase", "d2")].reason == {"reason": "not_in_baseline"}

        # Absolute violation wins over inconclusive change rules.
        failed = current_raw.check(
            baseline=base_side,
            min_rows=10,
            max_null_percentage_increase={"b": 0.0},
            forbid_value_changes=["b"],
            forbid_date_regression=["d2"],
        )
        assert failed.verdict == "fail", form

    # Lag promotion: d1 carries lag 1, overridden d2 stays at fresh lag 6.
    promoted = current_raw.for_promotion(baseline_override_canon)
    lags = json.loads(promoted.to_json())["date_lag_days"]
    assert lags["d1"] == 1
    assert lags["d2"] == 6

    # Absent null_tokens on baseline: neither column carries lag.
    baseline_absent = _with_null_tokens(baseline, None, form="canonical", present=False)
    promoted_absent = current_raw.for_promotion(baseline_absent)
    lags_absent = json.loads(promoted_absent.to_json())["date_lag_days"]
    assert lags_absent["d1"] == 6
    assert lags_absent["d2"] == 6

    # Equivalent version-1 object carries both lags.
    baseline_equiv = _with_null_tokens(baseline, _common_markers_object(), form="canonical")
    promoted_equiv = current_raw.for_promotion(baseline_equiv)
    lags_equiv = json.loads(promoted_equiv.to_json())["date_lag_days"]
    assert lags_equiv["d1"] == 1
    assert lags_equiv["d2"] == 1


def test_a_flat_summary_reads_back_with_its_semantics_in_writer_order() -> None:
    """A flat summary read back keeps `metric_semantics` as written, with
    `null_tokens` in the slot the writer gave it."""
    flat = dp.profile({"a": [1, 2, None], "b": ["x", "NA", "y"]}).to_dict()
    for null_tokens in ("common_markers", _common_markers_object()):
        flat["metric_semantics"]["null_tokens"] = null_tokens
        written = json.dumps(flat["metric_semantics"])
        again = dp.ProfileReport.from_dict(json.loads(json.dumps(flat))).to_dict()
        assert json.dumps(again["metric_semantics"]) == written
