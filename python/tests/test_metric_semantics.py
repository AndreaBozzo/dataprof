"""Reports record how they measured, so comparisons across releases can tell (#675)."""

import json
from pathlib import Path

import dataprof
import pytest
from jsonschema import Draft202012Validator

FIXTURES = Path(__file__).parents[2] / "tests/fixtures"
CURRENT = {
    "text_length_unit": "unicode_scalar",
    "null_tokens": "common_markers",
    "struct_parent_nulls": "propagated",
    "pattern_match_count": "validated",
    "shape_moments": "adjusted_sample",
    "statistic_rounding": "four_decimals_twelve_significant",
    "range_rule_count": "violating_values",
    "key_uniqueness_units": "non_null_values",
    "distinct_ratio_units": "non_null_values",
    "outlier_units": "tested_values",
    "key_column_source": "declared",
    "accuracy_comparison": "exact_values",
    "json_number_reading": "literal_digits",
    "sampled_score_estimator": "population_weighted",
    "date_statistics": "every_value",
    "outlier_spread": "nonzero_iqr",
    "date_forms": "two_digit_years",
    "value_facts": "scan_tallies",
    "timeliness_staleness": "declared_only",
    "precision_scoring": "diagnostic_literal_scale",
    "accuracy_scoring": "rules_only",
    "completeness_scoring": "cell_share",
    "column_fingerprint": "xxh3_128_sum_v1",
    "row_fingerprint": "xxh3_128_row_sum_v1",
    "slash_date_consistency": "majority_order",
    "temporal_pair_order": "timestamp",
    "decimal_separator_values": "numbers",
    "declared_text_typing": "every_value_numeric",
}
# The same values the 0.11.0 fixture was profiled from, with the published wheel.
CITIES = {"city": ["東京", "Zürich", "Oslo", None]}


def _validator():
    schema = json.loads(
        (Path(__file__).parents[2] / "docs/schema/profile-report.v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    return Draft202012Validator(schema)


def _legacy_0_11():
    text = (FIXTURES / "legacy_0_11_non_ascii.summary.json").read_text(encoding="utf-8")
    return json.loads(text)


def test_a_new_report_records_its_semantics_in_both_documents():
    report = dataprof.profile(CITIES)
    assert report.metric_semantics == CURRENT
    summary = report.to_dict()
    canonical = json.loads(report.to_json())
    assert summary["metric_semantics"] == CURRENT
    assert canonical["metric_semantics"] == CURRENT
    for document in (summary, canonical):
        _validator().validate(document)
        assert dataprof.ProfileReport.from_dict(document).metric_semantics == CURRENT
    # A loaded flat summary exports through Python's own summary producer.
    assert dataprof.ProfileReport.from_dict(summary).to_dict() == summary


def test_a_0_11_report_reads_back_as_unknown_and_stays_unknown():
    document = _legacy_0_11()
    assert "metric_semantics" not in document
    restored = dataprof.ProfileReport.from_dict(document)
    assert restored.metric_semantics is None
    assert "metric_semantics" not in restored.to_dict()
    assert "metric_semantics" not in json.loads(restored.to_json())


def test_a_unit_change_is_not_reported_as_comparable():
    """The 0.11.0 wheel counted UTF-8 bytes; this build counts scalar values.

    Same data, different `max_length`. Only the comparison between two reports
    that both record their semantics may read that difference as data.
    """
    legacy = dataprof.ProfileReport.from_dict(_legacy_0_11())
    current = dataprof.profile(CITIES)
    assert legacy["city"].max_length == 7  # "Zürich" in UTF-8 bytes
    assert current["city"].max_length == 6  # ... in Unicode scalar values

    across = legacy.compare(current)["metric_semantics"]
    assert across == {"a": None, "b": CURRENT, "comparable": None}
    assert current.compare(legacy)["metric_semantics"]["comparable"] is None

    within = current.compare(dataprof.profile(CITIES))["metric_semantics"]
    assert within == {"a": CURRENT, "b": CURRENT, "comparable": True}

    # Recording the field without the text-length definition is still unknown,
    # on one side or on both.
    silent = current.to_dict()
    silent["metric_semantics"] = {}
    unknown = dataprof.ProfileReport.from_dict(silent)
    partial = unknown.compare(current)["metric_semantics"]
    assert partial == {"a": {}, "b": CURRENT, "comparable": None}
    assert unknown.compare(unknown)["metric_semantics"]["comparable"] is None


def test_a_report_without_the_null_vocabulary_is_not_comparable():
    """0.12 recorded its text-length unit, and counted only empty, null and nan.

    Its completeness figures used a smaller null vocabulary than this build's
    (#813), so a comparison with it cannot read a completeness change as data.
    """
    current = dataprof.profile({"x": ["1", "NA", "3"]})
    document = current.to_dict()
    document["metric_semantics"] = {"text_length_unit": "unicode_scalar"}
    release_0_12 = dataprof.ProfileReport.from_dict(document)
    assert release_0_12.metric_semantics == {"text_length_unit": "unicode_scalar"}
    assert release_0_12.compare(current)["metric_semantics"]["comparable"] is None
    assert current.compare(release_0_12)["metric_semantics"]["comparable"] is None


def test_a_report_without_the_pattern_and_moment_definitions_is_not_comparable():
    """Through 0.12 pattern counts took every regex match and the shape moments
    used another estimator, so a report recording only the older definitions
    cannot read a pattern or skewness change as data.
    """
    current = dataprof.profile(CITIES)
    document = current.to_dict()
    document["metric_semantics"] = {
        "text_length_unit": "unicode_scalar",
        "null_tokens": "common_markers",
    }
    older = dataprof.ProfileReport.from_dict(document)
    assert older.compare(current)["metric_semantics"]["comparable"] is None
    assert current.compare(older)["metric_semantics"]["comparable"] is None


def test_the_canonical_fixture_without_semantics_resaves_byte_identical(tmp_path):
    fixture = FIXTURES / "canonical_report.json"
    report = dataprof.ProfileReport.load(fixture)
    assert report.metric_semantics is None
    report.save(tmp_path / "report.json")
    assert (tmp_path / "report.json").read_text(encoding="utf-8") == fixture.read_text(
        encoding="utf-8"
    ).rstrip()


def _through_both_readers(value):
    report = dataprof.profile(CITIES)
    summary = report.to_dict()
    summary["metric_semantics"] = value
    canonical = json.loads(report.to_json())
    canonical["metric_semantics"] = value
    return summary, canonical


@pytest.mark.parametrize(
    "value",
    [
        None,
        "unicode_scalar",
        {"text_length_unit": "utf8_byte"},
        {"text_length_unit": 1},
        {"text_length_unit": None},
        {"null_tokens": "empty_null_nan"},
        {"null_tokens": None},
        {"pattern_match_count": "regex"},
        {"pattern_match_count": None},
        {"shape_moments": "population"},
        {"shape_moments": None},
        {"range_rule_count": "rule_failures"},
        {"range_rule_count": None},
        {"key_uniqueness_units": "rows"},
        {"key_uniqueness_units": None},
        {"distinct_ratio_units": "rows"},
        {"distinct_ratio_units": None},
        {"outlier_units": "numeric_values"},
        {"outlier_units": None},
        {"key_column_source": "name_heuristic"},
        {"key_column_source": None},
        {"accuracy_comparison": "nearest_f64"},
        {"accuracy_comparison": None},
        {"json_number_reading": "nearest_f64"},
        {"json_number_reading": None},
        {"sampled_score_estimator": "pooled_sample"},
        {"sampled_score_estimator": None},
        {"date_statistics": "retained_sample"},
        {"date_statistics": None},
        {"outlier_spread": "every_column"},
        {"outlier_spread": None},
        {"date_forms": "plain_spaced_datetimes"},
        {"date_forms": None},
        {"value_facts": "retained_sample"},
        {"value_facts": None},
    ],
    ids=[
        "null",
        "string",
        "unknown-unit",
        "non-string-unit",
        "null-unit",
        "unknown-null-tokens",
        "null-null-tokens",
        "unknown-pattern-count",
        "null-pattern-count",
        "unknown-shape-moments",
        "null-shape-moments",
        "unknown-range-rule-count",
        "null-range-rule-count",
        "unknown-key-uniqueness-units",
        "null-key-uniqueness-units",
        "unknown-distinct-ratio-units",
        "null-distinct-ratio-units",
        "unknown-outlier-units",
        "null-outlier-units",
        "unknown-key-column-source",
        "null-key-column-source",
        "unknown-accuracy-comparison",
        "null-accuracy-comparison",
        "unknown-json-number-reading",
        "null-json-number-reading",
        "unknown-sampled-score-estimator",
        "null-sampled-score-estimator",
        "unknown-date-statistics",
        "null-date-statistics",
        "unknown-outlier-spread",
        "null-outlier-spread",
        "unknown-date-forms",
        "null-date-forms",
        "unknown-value-facts",
        "null-value-facts",
    ],
)
def test_malformed_semantics_are_rejected_by_both_readers(value):
    summary, canonical = _through_both_readers(value)
    with pytest.raises(ValueError, match="metric_semantics"):
        dataprof.ProfileReport.from_dict(summary)
    # Serde's messages name the type or variant, not the field path.
    with pytest.raises(ValueError, match="Invalid report document"):
        dataprof.ProfileReport.from_json(json.dumps(canonical))


@pytest.mark.parametrize(
    "value",
    [{}, CURRENT, {**CURRENT, "grapheme_policy": "extended"}],
    ids=["empty", "current", "unknown-definition"],
)
def test_both_readers_agree_on_accepted_semantics(value):
    summary, canonical = _through_both_readers(value)
    flat = dataprof.ProfileReport.from_dict(summary).metric_semantics
    native = dataprof.ProfileReport.from_json(json.dumps(canonical)).metric_semantics
    assert flat == native


@pytest.mark.parametrize("dialect", ["summary", "canonical"])
@pytest.mark.parametrize(
    "value",
    [
        None,
        {"text_length_unit": None},
        {"null_tokens": None},
        {"pattern_match_count": None},
        {"shape_moments": None},
        {"range_rule_count": None},
        {"key_uniqueness_units": None},
        {"distinct_ratio_units": None},
        {"outlier_units": None},
        {"key_column_source": None},
        {"accuracy_comparison": None},
        {"json_number_reading": None},
        {"sampled_score_estimator": None},
        {"date_statistics": None},
        {"outlier_spread": None},
        {"date_forms": None},
        {"value_facts": None},
    ],
    ids=[
        "null",
        "null-unit",
        "null-null-tokens",
        "null-pattern-count",
        "null-shape-moments",
        "null-range-rule-count",
        "null-key-uniqueness-units",
        "null-distinct-ratio-units",
        "null-outlier-units",
        "null-key-column-source",
        "null-accuracy-comparison",
        "null-json-number-reading",
        "null-sampled-score-estimator",
        "null-date-statistics",
        "null-outlier-spread",
        "null-date-forms",
        "null-value-facts",
    ],
)
def test_the_schema_rejects_what_the_readers_reject(dialect, value):
    report = dataprof.profile(CITIES)
    document = report.to_dict() if dialect == "summary" else json.loads(report.to_json())
    document["metric_semantics"] = value
    assert not _validator().is_valid(document)


@pytest.mark.parametrize(
    "retired_definition",
    [
        "every_value",
        "every_value_consistency_precision",
        "every_value_consistency_precision_accuracy_rules",
        "every_value_consistency_precision_accuracy_rules_timeliness",
        "every_value_sampled_bounds",
    ],
)
def test_unreleased_value_facts_are_rejected_by_both_readers(retired_definition):
    summary, canonical = _through_both_readers({**CURRENT, "value_facts": retired_definition})
    assert not _validator().is_valid(summary)
    with pytest.raises(ValueError, match="metric_semantics"):
        dataprof.ProfileReport.from_dict(summary)
    with pytest.raises(ValueError, match="Invalid report document"):
        dataprof.ProfileReport.from_json(json.dumps(canonical))
