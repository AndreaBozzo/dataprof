//! Readers, JSON Schema, comparability and quality-gate guards for recorded
//! `metric_semantics.null_tokens` vocabularies (#846, step 2).
//!
//! No writer produces the version-1 object form yet; these guards use
//! hand-authored canonical and flat summary fixtures to exercise both forms,
//! malformed inputs, per-column overrides, three-way comparison, gate reasons,
//! absolute-violation precedence and carried date lag promotion.
//!
//! `python/tests/test_null_tokens_reader.py` is the Python twin.

use std::io::Write;

use chrono::NaiveDate;
use dataprof::{
    CheckCode, CheckStatus, DiagnosticCode, NotEvaluated, NullTokenSet, ProfileReport, Profiler,
    QualityDimension, QualityPolicy, ReportDelta, ReportSide, Verdict,
};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

fn committed_schema() -> Value {
    serde_json::from_str(include_str!(
        "../../docs/schema/profile-report.v1.schema.json"
    ))
    .expect("committed profile report schema must be valid JSON")
}

fn schema_validator() -> jsonschema::Validator {
    jsonschema::draft202012::options()
        .build(&committed_schema())
        .expect("committed profile report schema must compile")
}

fn profile_csv(contents: &str) -> ProfileReport {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn profile_csv_on(contents: &str, reference_date: NaiveDate) -> ProfileReport {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    Profiler::new()
        .reference_date(reference_date)
        .analyze_file(file.path())
        .unwrap()
}

fn common_markers_object() -> Value {
    json!({
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": []
    })
}

fn add_nd_and_sentinel_object() -> Value {
    json!({
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "ND", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2"]
    })
}

fn replace_empty_object() -> Value {
    json!({
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": [],
        "ascii_insensitive": [],
        "numeric_rule": "decimal_value_v1",
        "numbers": []
    })
}

fn override_rule_add_sentinel() -> Value {
    json!({
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["", "#N/A", "N/A", "NA", "ND", "None", "\\N", "n/a"],
        "ascii_insensitive": ["nan", "null"],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2"]
    })
}

fn with_null_tokens_canonical(report: &ProfileReport, value: Option<Value>) -> ProfileReport {
    let mut doc = serde_json::to_value(report).unwrap();
    let semantics = doc["metric_semantics"].as_object_mut().unwrap();
    match value {
        Some(v) => {
            semantics.insert("null_tokens".to_string(), v);
        }
        None => {
            semantics.remove("null_tokens");
        }
    }
    serde_json::from_value(doc).unwrap()
}

fn with_null_tokens_summary(report: &ProfileReport, value: Option<Value>) -> ReportSide {
    let mut doc: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let semantics = doc["metric_semantics"].as_object_mut().unwrap();
    match value {
        Some(v) => {
            semantics.insert("null_tokens".to_string(), v);
        }
        None => {
            semantics.remove("null_tokens");
        }
    }
    ReportSide::from_summary_json(&doc.to_string()).unwrap()
}

fn all_side_pairings(
    a_canonical: &ProfileReport,
    b_canonical: &ProfileReport,
) -> Vec<(&'static str, ReportDelta)> {
    let a_flat = ReportSide::from_summary_json(&a_canonical.summary_json().unwrap()).unwrap();
    let b_flat = ReportSide::from_summary_json(&b_canonical.summary_json().unwrap()).unwrap();
    let a_live = ReportSide::from_report(a_canonical);
    let b_live = ReportSide::from_report(b_canonical);
    vec![
        (
            "report/report",
            ReportDelta::between_sides(&a_live, &b_live),
        ),
        (
            "summary/summary",
            ReportDelta::between_sides(&a_flat, &b_flat),
        ),
        (
            "report/summary",
            ReportDelta::between_sides(&a_live, &b_flat),
        ),
        (
            "summary/report",
            ReportDelta::between_sides(&a_flat, &b_live),
        ),
    ]
}

#[test]
fn reader_accepts_and_roundtrips_default_custom_and_per_column_forms() {
    let validator = schema_validator();
    let base = profile_csv("a,b\n1,10\n2,20\n3,30\n");

    let mut per_column = common_markers_object();
    per_column["columns"] = json!({
        "z_col": {
            "typed": "source_null_missing_or_nan",
            "trim": "rust_whitespace",
            "exact": [],
            "ascii_insensitive": [],
            "numeric_rule": "decimal_value_v1",
            "numbers": []
        },
        "b": override_rule_add_sentinel(),
    });

    let numeric_edges = json!({
        "version": 1,
        "typed": "source_null_missing_or_nan",
        "trim": "rust_whitespace",
        "exact": ["001"],
        "ascii_insensitive": [],
        "numeric_rule": "decimal_value_v1",
        "numbers": ["-2e2", "-5e-2", "-999", "0", "15e-1", "9007199254740992", "9007199254740993"]
    });

    for (label, value) in [
        ("common_markers string", json!("common_markers")),
        ("common_markers object", common_markers_object()),
        ("replace empty", replace_empty_object()),
        ("add ND and -2e2", add_nd_and_sentinel_object()),
        ("numeric edges", numeric_edges),
        ("per-column overrides", per_column),
    ] {
        let mut canonical = serde_json::to_value(&base).unwrap();
        canonical["metric_semantics"]["null_tokens"] = value.clone();
        canonical["metric_semantics"]["future_additive_definition"] = json!("v1");
        assert!(
            validator.is_valid(&canonical),
            "[{label}] canonical failed schema validation"
        );
        let decoded: ProfileReport = serde_json::from_value(canonical).unwrap();
        let reencoded = serde_json::to_value(&decoded).unwrap();
        assert_eq!(
            reencoded["metric_semantics"]["null_tokens"], value,
            "[{label}] canonical round-trip"
        );
        assert!(
            reencoded["metric_semantics"]
                .get("future_additive_definition")
                .is_none()
        );

        let mut summary: Value = serde_json::from_str(&base.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["null_tokens"] = value.clone();
        summary["metric_semantics"]["future_additive_definition"] = json!("v1");
        assert!(
            validator.is_valid(&summary),
            "[{label}] summary failed schema validation"
        );
        ReportSide::from_summary_json(&summary.to_string())
            .unwrap_or_else(|e| panic!("[{label}] flat summary decode failed: {e}"));
    }

    // Omitted `null_tokens` and omitted `metric_semantics` both survive load/resave as absent.
    let mut no_field = serde_json::to_value(&base).unwrap();
    no_field["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("null_tokens");
    assert!(validator.is_valid(&no_field));
    let decoded_no_field: ProfileReport = serde_json::from_value(no_field).unwrap();
    assert_eq!(
        decoded_no_field
            .metric_semantics
            .as_ref()
            .unwrap()
            .null_tokens,
        None
    );
    assert!(
        serde_json::to_value(&decoded_no_field).unwrap()["metric_semantics"]
            .get("null_tokens")
            .is_none()
    );

    let mut no_semantics = serde_json::to_value(&base).unwrap();
    no_semantics
        .as_object_mut()
        .unwrap()
        .remove("metric_semantics");
    assert!(validator.is_valid(&no_semantics));
    let decoded_no_semantics: ProfileReport = serde_json::from_value(no_semantics).unwrap();
    assert_eq!(decoded_no_semantics.metric_semantics, None);
    assert!(
        serde_json::to_value(&decoded_no_semantics)
            .unwrap()
            .get("metric_semantics")
            .is_none()
    );
}

#[test]
fn reader_rejects_malformed_null_tokens_in_canonical_and_flat_summary() {
    let validator = schema_validator();
    let base = profile_csv("a,b\n1,10\n2,20\n");

    let mut schema_and_reader_bad: Vec<(&str, Value)> = vec![
        ("explicit null", Value::Null),
        ("unknown string", json!("empty_null_nan")),
        ("unknown custom string", json!("custom")),
        ("integer", json!(1)),
        ("array", json!(["NA"])),
        ("bool", json!(false)),
    ];
    for bad_version in [
        json!(0),
        json!(2),
        json!("1"),
        json!(1.5),
        json!(true),
        Value::Null,
    ] {
        let mut obj = common_markers_object();
        obj["version"] = bad_version;
        schema_and_reader_bad.push(("bad version", obj));
    }
    for missing in [
        "version",
        "typed",
        "trim",
        "exact",
        "ascii_insensitive",
        "numeric_rule",
        "numbers",
    ] {
        let mut obj = common_markers_object();
        obj.as_object_mut().unwrap().remove(missing);
        schema_and_reader_bad.push(("missing top-level member", obj));
    }
    for (field, bad_val) in [
        ("typed", json!("typed_only")),
        ("trim", json!("ascii_only")),
        ("numeric_rule", json!("f64_v1")),
        ("exact", json!("NA")),
        ("exact", json!([1])),
        ("exact", json!([null])),
        ("exact", json!(["ND", "ND"])),
        ("ascii_insensitive", json!("null")),
        ("ascii_insensitive", json!(["null", "null"])),
        ("numbers", json!([-200])),
        ("numbers", json!(["-2e2", "-2e2"])),
        ("columns", json!({})),
        ("columns", Value::Null),
        ("columns", json!([])),
    ] {
        let mut obj = common_markers_object();
        obj[field] = bad_val;
        schema_and_reader_bad.push((field, obj));
    }
    for missing_col_field in [
        "typed",
        "trim",
        "exact",
        "ascii_insensitive",
        "numeric_rule",
        "numbers",
    ] {
        let mut col = override_rule_add_sentinel();
        col.as_object_mut().unwrap().remove(missing_col_field);
        let mut obj = common_markers_object();
        obj["columns"] = json!({"b": col});
        schema_and_reader_bad.push(("missing column override member", obj));
    }

    // Semantic rejections enforced by readers beyond Draft 2020-12 JSON Schema
    // (additive-open objects + float 1.0 version + token normalization + column-equals-default).
    let mut reader_only_bad: Vec<(&str, Value)> = Vec::new();
    let mut float_one = common_markers_object();
    float_one["version"] = json!(1.0);
    reader_only_bad.push(("version 1.0 float", float_one));
    for (field, bad_val) in [
        ("exact", json!([" NA"])),
        ("exact", json!(["NA "])),
        ("exact", json!([" "])),
        ("exact", json!(["-200"])),
        ("exact", json!(["-2e2"])),
        ("exact", json!(["0"])),
        ("exact", json!(["1.5"])),
        ("exact", json!(["NULL"])),
        ("exact", json!(["null"])),
        ("ascii_insensitive", json!(["NULL"])),
        ("ascii_insensitive", json!(["NaN"])),
        ("ascii_insensitive", json!([""])),
        ("ascii_insensitive", json!(["-"])),
        ("ascii_insensitive", json!(["1e2"])),
        ("ascii_insensitive", json!([" null"])),
        ("numbers", json!(["-200"])),
        ("numbers", json!(["-200.0"])),
        ("numbers", json!(["-2E2"])),
        ("numbers", json!(["-2e+2"])),
        ("numbers", json!(["-2e02"])),
        ("numbers", json!(["-0"])),
        ("numbers", json!(["+0"])),
        ("numbers", json!(["0.0"])),
        ("numbers", json!(["0e0"])),
        ("numbers", json!(["-999e0"])),
        ("numbers", json!(["+999"])),
        ("numbers", json!(["1.5"])),
        ("numbers", json!(["001"])),
        ("numbers", json!(["nan"])),
        ("numbers", json!(["inf"])),
        ("numbers", json!([""])),
        ("numbers", json!([" -2e2 "])),
    ] {
        let mut obj = common_markers_object();
        obj[field] = bad_val;
        reader_only_bad.push((field, obj));
    }

    let mut extra_top = common_markers_object();
    extra_top["unknown_rule"] = json!(true);
    reader_only_bad.push(("unknown top-level member", extra_top));

    let mut equal_col = common_markers_object();
    let mut default_without_version = common_markers_object();
    default_without_version
        .as_object_mut()
        .unwrap()
        .remove("version");
    equal_col["columns"] = json!({"b": default_without_version});
    reader_only_bad.push(("column override equal to default", equal_col));

    let mut col_with_version = common_markers_object();
    let mut bad_col = override_rule_add_sentinel();
    bad_col["version"] = json!(1);
    col_with_version["columns"] = json!({"b": bad_col});
    reader_only_bad.push(("column override with version", col_with_version));

    let mut col_with_nested_columns = common_markers_object();
    let mut nested_col = override_rule_add_sentinel();
    nested_col["columns"] = json!({"a": override_rule_add_sentinel()});
    col_with_nested_columns["columns"] = json!({"b": nested_col});
    reader_only_bad.push((
        "column override with nested columns",
        col_with_nested_columns,
    ));

    for (label, value) in &schema_and_reader_bad {
        let mut canonical = serde_json::to_value(&base).unwrap();
        canonical["metric_semantics"]["null_tokens"] = value.clone();
        assert!(
            !validator.is_valid(&canonical),
            "[{label}] schema should reject canonical: {value}"
        );
        assert!(
            serde_json::from_value::<ProfileReport>(canonical).is_err(),
            "[{label}] canonical reader should reject: {value}"
        );

        let mut summary: Value = serde_json::from_str(&base.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["null_tokens"] = value.clone();
        assert!(
            !validator.is_valid(&summary),
            "[{label}] schema should reject summary: {value}"
        );
        assert!(
            ReportSide::from_summary_json(&summary.to_string()).is_err(),
            "[{label}] flat summary reader should reject: {value}"
        );
    }

    for (label, value) in &reader_only_bad {
        let mut canonical = serde_json::to_value(&base).unwrap();
        canonical["metric_semantics"]["null_tokens"] = value.clone();
        assert!(
            serde_json::from_value::<ProfileReport>(canonical).is_err(),
            "[{label}] canonical reader should reject: {value}"
        );

        let mut summary: Value = serde_json::from_str(&base.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["null_tokens"] = value.clone();
        assert!(
            ReportSide::from_summary_json(&summary.to_string()).is_err(),
            "[{label}] flat summary reader should reject: {value}"
        );
    }
}

#[test]
fn canonical_equal_definitions_written_differently_compare_equal() {
    let live = profile_csv("a,b\n1,10\n2,20\n3,30\n");
    let as_object = with_null_tokens_canonical(&live, Some(common_markers_object()));
    assert_eq!(
        as_object.metric_semantics.as_ref().unwrap().null_tokens,
        Some(NullTokenSet::CommonMarkers)
    );

    // Unsorted array order and reversed `columns` key order canonicalize and compare equal.
    let custom_canonical = json!({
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
                "numbers": []
            },
            "b": {
                "typed": "source_null_missing_or_nan",
                "trim": "rust_whitespace",
                "exact": ["-"],
                "ascii_insensitive": [],
                "numeric_rule": "decimal_value_v1",
                "numbers": []
            }
        }
    });
    let custom_reordered = json!({
        "numbers": ["-999", "-2e2"],
        "numeric_rule": "decimal_value_v1",
        "ascii_insensitive": ["null", "nan"],
        "exact": ["ND", ""],
        "trim": "rust_whitespace",
        "typed": "source_null_missing_or_nan",
        "version": 1,
        "columns": {
            "b": {
                "numbers": [],
                "numeric_rule": "decimal_value_v1",
                "ascii_insensitive": [],
                "exact": ["-"],
                "trim": "rust_whitespace",
                "typed": "source_null_missing_or_nan"
            },
            "a": {
                "numbers": [],
                "numeric_rule": "decimal_value_v1",
                "ascii_insensitive": [],
                "exact": [],
                "trim": "rust_whitespace",
                "typed": "source_null_missing_or_nan"
            }
        }
    });
    let r1 = with_null_tokens_canonical(&live, Some(custom_canonical.clone()));
    let r2 = with_null_tokens_canonical(&live, Some(custom_reordered));
    assert_eq!(
        serde_json::to_value(&r2).unwrap()["metric_semantics"]["null_tokens"],
        custom_canonical
    );

    for (pair_label, a, b) in [
        ("string vs object default", &live, &as_object),
        ("reordered custom vs canonical custom", &r1, &r2),
    ] {
        for (form, delta) in all_side_pairings(a, b) {
            assert_eq!(
                delta.metric_semantics.comparable,
                Some(true),
                "{pair_label}/{form}"
            );
            assert_eq!(delta.quality_score.abs, Some(0.0), "{pair_label}/{form}");
            for col in &delta.columns {
                assert_eq!(
                    col.null_pct_delta,
                    Some(0.0),
                    "{pair_label}/{form}/{}",
                    col.name
                );
                assert_eq!(
                    col.fingerprint_changed,
                    Some(false),
                    "{pair_label}/{form}/{}",
                    col.name
                );
                for (stat, change) in &col.statistics {
                    assert!(
                        change.delta.is_some(),
                        "{pair_label}/{form}/{}/{stat:?} should have a delta",
                        col.name
                    );
                }
            }
        }
    }
}

#[test]
fn compare_unequal_and_absent_vocabularies_suppress_deltas_and_preserve_raw_facts() {
    let base = profile_csv("a,b\n1,10\n2,20\n3,30\n");
    let next = profile_csv("a,b\n1,10\n2,25\n3,40\n4,50\n");

    let custom_base = with_null_tokens_canonical(&base, Some(add_nd_and_sentinel_object()));
    let missing_base = with_null_tokens_canonical(&base, None);
    let missing_next = with_null_tokens_canonical(&next, None);

    // 1. Unequal vocabularies across all four canonical/summary pairings.
    for (form, delta) in all_side_pairings(&custom_base, &next) {
        assert_eq!(delta.metric_semantics.comparable, Some(false), "{form}");
        assert!(delta.metric_semantics.a.is_some(), "{form}");
        assert!(delta.metric_semantics.b.is_some(), "{form}");

        // Report-level scores: raw side values kept, deltas suppressed.
        assert!(delta.quality_score.a.is_some(), "{form}");
        assert!(delta.quality_score.b.is_some(), "{form}");
        assert_eq!(delta.quality_score.abs, None, "{form}");
        assert_eq!(delta.quality_score.rel_pct, None, "{form}");
        for dim in &delta.dimensions {
            assert_eq!(dim.score.abs, None, "{form}/{:?}", dim.dimension);
            assert_eq!(dim.score.rel_pct, None, "{form}/{:?}", dim.dimension);
        }

        // Row counts and schema remain usable.
        assert_eq!(delta.reports.a.rows_processed, Some(3), "{form}");
        assert_eq!(delta.reports.b.rows_processed, Some(4), "{form}");
        assert_eq!(delta.schema.common, ["a", "b"], "{form}");

        // Per-column deltas and fingerprint suppressed; raw side values kept.
        for col in &delta.columns {
            assert!(col.null_pct_a.is_some(), "{form}/{}", col.name);
            assert!(col.null_pct_b.is_some(), "{form}/{}", col.name);
            assert_eq!(col.null_pct_delta, None, "{form}/{}", col.name);
            assert!(col.data_type_a.is_some(), "{form}/{}", col.name);
            assert!(col.data_type_b.is_some(), "{form}/{}", col.name);
            assert_eq!(col.fingerprint_changed, None, "{form}/{}", col.name);
            assert_eq!(col.statistics.len(), 6, "{form}/{}", col.name);
            for (stat, change) in &col.statistics {
                assert!(change.a.is_some(), "{form}/{}/{stat:?}", col.name);
                assert!(change.b.is_some(), "{form}/{}/{stat:?}", col.name);
                assert_eq!(change.delta, None, "{form}/{}/{stat:?}", col.name);
                assert_eq!(change.rel_pct, None, "{form}/{}/{stat:?}", col.name);
            }
        }
    }

    // 2. Known mismatch beside an unrelated missing semantics field MUST be Some(false), not None.
    let mut partial_mismatch_doc = serde_json::to_value(&custom_base).unwrap();
    partial_mismatch_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("text_length_unit");
    let partial_mismatch: ProfileReport = serde_json::from_value(partial_mismatch_doc).unwrap();
    for (form, delta) in all_side_pairings(&partial_mismatch, &next) {
        assert_eq!(
            delta.metric_semantics.comparable,
            Some(false),
            "{form}: known null_tokens mismatch beside missing text_length_unit must be false"
        );
    }

    // 3. Absent null_tokens on one side or both sides -> unknown (None) with deltas suppressed.
    for (label, a, b) in [
        ("left absent", &missing_base, &next),
        ("right absent", &base, &missing_next),
        ("both absent", &missing_base, &missing_next),
    ] {
        for (form, delta) in all_side_pairings(a, b) {
            assert_eq!(delta.metric_semantics.comparable, None, "{label}/{form}");
            assert_eq!(delta.quality_score.abs, None, "{label}/{form}");
            for col in &delta.columns {
                assert_eq!(col.null_pct_delta, None, "{label}/{form}/{}", col.name);
                assert_eq!(col.fingerprint_changed, None, "{label}/{form}/{}", col.name);
                for (stat, change) in &col.statistics {
                    assert_eq!(change.delta, None, "{label}/{form}/{}/{stat:?}", col.name);
                }
            }
        }
    }
}

#[test]
fn per_column_override_gates_only_affected_columns_and_report_scores() {
    let day1 = NaiveDate::from_ymd_opt(2026, 6, 10).unwrap();
    let baseline = profile_csv_on(
        "a,b,d\n1,10,2026-06-08\n2,20,2026-06-09\n3,30,2026-06-10\n",
        day1,
    );
    let current_raw = profile_csv_on(
        "a,b,d\n1,10,2026-06-08\n2,20,2026-06-09\n3,30,2026-06-10\n",
        day1,
    );

    // Override ONLY column `b` on `current`; `a` and `d` keep `common_markers`.
    let mut override_b = common_markers_object();
    override_b["columns"] = json!({"b": override_rule_add_sentinel()});
    let current = with_null_tokens_canonical(&current_raw, Some(override_b));

    for (form, delta) in all_side_pairings(&baseline, &current) {
        assert_eq!(delta.metric_semantics.comparable, Some(false), "{form}");
        // Report-level scores mix `b` -> suppressed.
        assert_eq!(delta.quality_score.abs, None, "{form}");
        for dim in &delta.dimensions {
            assert_eq!(dim.score.abs, None, "{form}/{:?}", dim.dimension);
        }
        // `a` and `d` stay comparable; `b` is suppressed.
        for col in &delta.columns {
            match col.name.as_str() {
                "a" => {
                    assert_eq!(col.null_pct_delta, Some(0.0), "{form}/a");
                    assert_eq!(col.fingerprint_changed, Some(false), "{form}/a");
                    for (stat, change) in &col.statistics {
                        assert!(change.delta.is_some(), "{form}/a/{stat:?}");
                    }
                }
                "b" => {
                    assert_eq!(col.null_pct_delta, None, "{form}/b");
                    assert_eq!(col.fingerprint_changed, None, "{form}/b");
                    for (stat, change) in &col.statistics {
                        assert_eq!(change.delta, None, "{form}/b/{stat:?}");
                    }
                }
                "d" => {
                    assert_eq!(col.null_pct_delta, Some(0.0), "{form}/d");
                    assert_eq!(col.fingerprint_changed, Some(false), "{form}/d");
                }
                _ => {}
            }
        }
    }

    // Gate checks: rules on `a` and `d` pass; rules on `b` and scores are definition_not_comparable(null_tokens);
    // row counts and column presence still decide.
    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .max_row_count_drop(0.0)
        .max_row_count_growth(0.0)
        .max_null_percentage_increase("a", 0.0)
        .max_null_percentage_increase("b", 0.0)
        .max_null_count_increase("a", 0)
        .max_null_count_increase("b", 0)
        .max_distinct_drop("a", 0.0)
        .max_distinct_drop("b", 0.0)
        .forbid_value_changes(["a", "b"])
        .forbid_date_regression(["d"])
        .max_date_lag_increase("d", 0);

    let result = policy
        .evaluate_against(&current, &ReportSide::from_report(&baseline))
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);

    for check in &result.checks {
        match (check.code, check.column.as_deref()) {
            (CheckCode::MaxQualityScoreDrop | CheckCode::MaxDimensionScoreDrop, _)
            | (
                CheckCode::MaxNullPercentageIncrease
                | CheckCode::MaxNullCountIncrease
                | CheckCode::MaxDistinctDrop
                | CheckCode::ForbidValueChanges,
                Some("b"),
            ) => {
                assert!(
                    matches!(
                        check.not_evaluated(),
                        Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                            if definition == "null_tokens"
                    ),
                    "expected null_tokens definition_not_comparable for {:?}/{:?}, got {:?}",
                    check.code,
                    check.column,
                    check.status
                );
            }
            (CheckCode::MaxRowCountDrop | CheckCode::MaxRowCountGrowth, _)
            | (
                CheckCode::MaxNullPercentageIncrease
                | CheckCode::MaxNullCountIncrease
                | CheckCode::MaxDistinctDrop
                | CheckCode::ForbidValueChanges,
                Some("a"),
            )
            | (CheckCode::ForbidDateRegression | CheckCode::MaxDateLagIncrease, Some("d")) => {
                assert_eq!(
                    check.status,
                    CheckStatus::Passed,
                    "expected Passed for {:?}/{:?}, got {:?}",
                    check.code,
                    check.column,
                    check.status
                );
            }
            other => panic!("unexpected check {other:?}"),
        }
    }

    // Schema diagnostics: `ColumnTypeChanged` and `ColumnAllNull` are suppressed on `b` (overridden)
    // while still emitted on `a`, and column presence (`ColumnRemoved`/`ColumnAdded`) stays usable.
    let diag_baseline = profile_csv_on(
        "a,b,d,gone\n1,10,2026-06-08,x\n2,20,2026-06-09,y\n3,30,2026-06-10,z\n",
        day1,
    );
    let retyped_raw = profile_csv_on(
        "a,b,d,added\nfoo,bar,2026-06-08,u\nbaz,qux,2026-06-09,v\n",
        day1,
    );
    let mut override_b2 = common_markers_object();
    let mut col_b_rule = replace_empty_object();
    col_b_rule.as_object_mut().unwrap().remove("version");
    override_b2["columns"] = json!({"b": col_b_rule});
    let retyped = with_null_tokens_canonical(&retyped_raw, Some(override_b2));
    let diag_result = QualityPolicy::new()
        .max_row_count_drop(100.0)
        .evaluate_against(&retyped, &ReportSide::from_report(&diag_baseline))
        .unwrap();
    let diag_codes: Vec<(DiagnosticCode, &str)> = diag_result
        .baseline
        .as_ref()
        .unwrap()
        .diagnostics
        .iter()
        .map(|d| (d.code, d.column.as_str()))
        .collect();
    assert!(diag_codes.contains(&(DiagnosticCode::ColumnTypeChanged, "a")));
    assert!(!diag_codes.contains(&(DiagnosticCode::ColumnTypeChanged, "b")));
    assert!(diag_codes.contains(&(DiagnosticCode::ColumnRemoved, "gone")));
    assert!(diag_codes.contains(&(DiagnosticCode::ColumnAdded, "added")));
}

#[test]
fn gate_covers_fingerprint_date_regression_lag_and_absolute_failure_precedence() {
    let day1 = NaiveDate::from_ymd_opt(2026, 6, 10).unwrap();
    let day2 = NaiveDate::from_ymd_opt(2026, 6, 12).unwrap();
    let baseline_raw = profile_csv_on("v,d\n1,2026-06-09\n2,2026-06-10\n", day1);
    let current = profile_csv_on("v,d\n1,2026-06-08\n2,2026-06-09\n", day2);

    let custom_canonical = with_null_tokens_canonical(&baseline_raw, Some(replace_empty_object()));
    let custom_summary = with_null_tokens_summary(&baseline_raw, Some(replace_empty_object()));
    let absent_canonical = with_null_tokens_canonical(&baseline_raw, None);
    let absent_summary = with_null_tokens_summary(&baseline_raw, None);

    let change_policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .max_null_percentage_increase("v", 0.0)
        .max_null_count_increase("v", 0)
        .max_distinct_drop("v", 0.0)
        .forbid_value_changes(["v"])
        .forbid_date_regression(["d"])
        .max_date_lag_increase("d", 0)
        .max_row_count_drop(0.0);

    for (label, baseline, is_summary) in [
        (
            "custom canonical",
            ReportSide::from_report(&custom_canonical),
            false,
        ),
        ("custom summary", custom_summary, true),
        (
            "absent canonical",
            ReportSide::from_report(&absent_canonical),
            false,
        ),
        ("absent summary", absent_summary, true),
    ] {
        let result = change_policy.evaluate_against(&current, &baseline).unwrap();
        assert_eq!(result.verdict, Verdict::Inconclusive, "{label}");
        for check in &result.checks {
            if check.code == CheckCode::MaxRowCountDrop {
                assert_eq!(check.status, CheckStatus::Passed, "{label}/row_count");
            } else if check.code == CheckCode::MaxDateLagIncrease && is_summary {
                // Flat summaries do not carry `date_lag_days`, so lag reports `not_in_baseline`.
                assert_eq!(
                    check.not_evaluated(),
                    Some(&NotEvaluated::NotInBaseline),
                    "{label}/lag"
                );
            } else {
                assert!(
                    matches!(
                        check.not_evaluated(),
                        Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                            if definition == "null_tokens"
                    ),
                    "{label}/{:?}: expected null_tokens definition_not_comparable, got {:?}",
                    check.code,
                    check.status
                );
            }
        }

        // An absolute rule failure wins over inconclusive change rules -> verdict Fail.
        let combined = QualityPolicy::new()
            .min_rows(10)
            .max_null_percentage_increase("v", 0.0)
            .forbid_value_changes(["v"])
            .forbid_date_regression(["d"]);
        let combined_result = combined.evaluate_against(&current, &baseline).unwrap();
        assert_eq!(
            combined_result.verdict,
            Verdict::Fail,
            "{label}: absolute failure must win over inconclusive change rules"
        );
    }

    // First-run evaluation records `baseline_missing = true`, marks change rules
    // not applicable, and decides purely from absolute rules.
    let first_run = QualityPolicy::new()
        .min_rows(10)
        .max_null_percentage_increase("v", 0.0)
        .forbid_date_regression(["d"])
        .evaluate_first_run(&current)
        .unwrap();
    assert!(first_run.baseline_missing);
    assert_eq!(first_run.verdict, Verdict::Fail);
    assert_eq!(
        first_run
            .checks
            .iter()
            .filter(|c| c.status == CheckStatus::NotApplicable)
            .count(),
        2
    );
}

#[test]
fn for_promotion_does_not_carry_lag_across_differing_or_unknown_null_tokens() {
    let day1 = NaiveDate::from_ymd_opt(2026, 6, 10).unwrap();
    let day2 = NaiveDate::from_ymd_opt(2026, 6, 15).unwrap();
    let csv = "d1,d2\n2026-06-08,2026-06-08\n2026-06-09,2026-06-09\n";
    let baseline = profile_csv_on(csv, day1); // lag = 1 on d1 and d2
    let current = profile_csv_on(csv, day2); // lag = 6 on d1 and d2

    // 1. Matching default (`"common_markers"` vs `"common_markers"`): both carry lag 1.
    let promoted_same = current.for_promotion(&ReportSide::from_report(&baseline));
    assert_eq!(
        promoted_same.date_lag_days.as_ref().unwrap()["d1"],
        1,
        "matching default must carry d1 lag"
    );
    assert_eq!(
        promoted_same.date_lag_days.as_ref().unwrap()["d2"],
        1,
        "matching default must carry d2 lag"
    );

    // 2. Equivalent version-1 object vs `"common_markers"`: both carry lag 1.
    let baseline_obj = with_null_tokens_canonical(&baseline, Some(common_markers_object()));
    let promoted_equiv = current.for_promotion(&ReportSide::from_report(&baseline_obj));
    assert_eq!(promoted_equiv.date_lag_days.as_ref().unwrap()["d1"], 1);
    assert_eq!(promoted_equiv.date_lag_days.as_ref().unwrap()["d2"], 1);

    // 3. Unequal top-level vocabulary: neither column carries lag (both stay at current lag 6).
    let baseline_custom = with_null_tokens_canonical(&baseline, Some(add_nd_and_sentinel_object()));
    let promoted_unequal = current.for_promotion(&ReportSide::from_report(&baseline_custom));
    assert_eq!(promoted_unequal.date_lag_days.as_ref().unwrap()["d1"], 6);
    assert_eq!(promoted_unequal.date_lag_days.as_ref().unwrap()["d2"], 6);

    // 4. Absent null_tokens on baseline: neither column carries lag.
    let baseline_absent = with_null_tokens_canonical(&baseline, None);
    let promoted_absent = current.for_promotion(&ReportSide::from_report(&baseline_absent));
    assert_eq!(promoted_absent.date_lag_days.as_ref().unwrap()["d1"], 6);
    assert_eq!(promoted_absent.date_lag_days.as_ref().unwrap()["d2"], 6);

    // 5. Per-column override on `d2` only: `d1` carries lag 1, `d2` keeps fresh lag 6.
    let mut override_d2 = common_markers_object();
    override_d2["columns"] = json!({"d2": override_rule_add_sentinel()});
    let baseline_col_override = with_null_tokens_canonical(&baseline, Some(override_d2));
    let promoted_partial = current.for_promotion(&ReportSide::from_report(&baseline_col_override));
    assert_eq!(
        promoted_partial.date_lag_days.as_ref().unwrap()["d1"],
        1,
        "un-overridden d1 must still carry lag"
    );
    assert_eq!(
        promoted_partial.date_lag_days.as_ref().unwrap()["d2"],
        6,
        "overridden d2 must not carry lag across definitions"
    );
}

#[test]
fn rule_identifiers_must_be_strings() {
    // The derived enum decoder also takes the externally tagged map form, which
    // the schema forbids; a resave would quietly turn it into a string.
    let mut wrong = Vec::new();
    for field in ["typed", "trim", "numeric_rule"] {
        let mut top = replace_empty_object();
        let name = top[field].as_str().unwrap().to_string();
        top[field] = json!({ name.clone(): null });
        if serde_json::from_value::<NullTokenSet>(top).is_ok() {
            wrong.push(format!("top-level {field}"));
        }

        let mut rule = override_rule_add_sentinel();
        rule[field] = json!({ name: null });
        let mut nested = replace_empty_object();
        nested["columns"] = json!({ "v": rule });
        if serde_json::from_value::<NullTokenSet>(nested).is_ok() {
            wrong.push(format!("column {field}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "map-form rule identifiers accepted: {wrong:?}"
    );
    // The string form of the same fixture still reads.
    serde_json::from_value::<NullTokenSet>(replace_empty_object()).unwrap();
}

#[test]
fn lag_against_an_emptied_column_names_the_vocabulary_first() {
    // The baseline carries a lag on `d`; under another vocabulary the current
    // `d` has no newest date. The rule must say the definitions differ, not
    // that nothing was assessed, as the date regression rule already does.
    let day1 = NaiveDate::from_ymd_opt(2026, 6, 10).unwrap();
    let day2 = NaiveDate::from_ymd_opt(2026, 6, 12).unwrap();
    let baseline_raw = profile_csv_on("v,d\n1,2026-06-09\n2,2026-06-10\n", day1);
    let baseline = with_null_tokens_canonical(&baseline_raw, Some(replace_empty_object()));
    let current = profile_csv_on("v,d\n1,\n2,\n", day2);

    let result = QualityPolicy::new()
        .forbid_date_regression(["d"])
        .max_date_lag_increase("d", 0)
        .evaluate_against(&current, &ReportSide::from_report(&baseline))
        .unwrap();
    for code in [
        CheckCode::ForbidDateRegression,
        CheckCode::MaxDateLagIncrease,
    ] {
        let check = result.checks.iter().find(|c| c.code == code).unwrap();
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "null_tokens"
            ),
            "{code:?}: got {:?}",
            check.status
        );
    }
}
