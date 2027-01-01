//! The versioned JSON Schema of the quality gate result (#1135).
//!
//! `python/tests/test_gate_result_schema.py` validates what Python and
//! `python -m dataprof.check` write against the same committed document.

use dataprof::{
    CheckStatus, DataType, GATE_RESULT_SCHEMA_VERSION, GateResult, ProfileReport, Profiler,
    QualityPolicy, ReportSide, Verdict,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn committed_schema() -> Value {
    serde_json::from_str(include_str!("../../docs/schema/gate-result.v1.schema.json"))
        .expect("committed gate result schema must be valid JSON")
}

fn errors(instance: &Value) -> Vec<String> {
    jsonschema::draft202012::options()
        .build(&committed_schema())
        .expect("committed schema must compile without remote references")
        .iter_errors(instance)
        .map(|error| format!("{}: {error}", error.instance_path()))
        .collect()
}

fn profile(csv: &str) -> ProfileReport {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.csv");
    std::fs::write(&path, csv).unwrap();
    Profiler::new()
        .unique_keys(vec![vec!["id".into(), "amount".into()]])
        .value_counts_columns(["amount"])
        .analyze_file(&path)
        .unwrap()
}

fn document(result: &GateResult) -> Value {
    serde_json::to_value(result).unwrap()
}

const BASE: &str = "id,amount,note\n1,10,a\n2,20,b\n3,30,c\n4,40,d\n";
const NEXT: &str = "id,amount,extra\n1,ten,x\n1,ten,y\n3,30,z\n";

fn baseline_policy() -> QualityPolicy {
    QualityPolicy::new()
        .max_row_count_drop(50.0)
        .max_quality_score_drop(5.0)
        .max_null_count_increase_any(0)
        .max_distinct_drop("id", 10.0)
        .max_mean_change("id", 10.0)
        .forbid_value_changes(["amount"])
        .forbid_new_values(["amount"])
        .forbid_removed_columns()
        .forbid_added_columns()
        .unique_columns(["id"])
        .unique_keys([["id", "amount"]])
        .max_invalid_percentage("amount", 0.0)
        .max_invalid_count("amount", 0)
        .column_type("amount", DataType::Integer)
        .allowed_values("amount", ["10", "20", "30", "40"])
}

#[test]
fn the_committed_schema_is_current_and_valid_draft_2020_12() {
    let committed = committed_schema();
    assert_eq!(
        committed,
        dataprof_runtime::gate_result_schema_document(),
        "schema drift detected; run `cargo run --example generate_profile_schema`"
    );
    jsonschema::draft202012::meta::validate(&committed).expect("a valid Draft 2020-12 schema");
    assert_eq!(
        committed["$id"],
        format!(
            "https://andreabozzo.github.io/dataprof/schema/gate-result.v{GATE_RESULT_SCHEMA_VERSION}.schema.json"
        )
    );
    assert_eq!(
        committed["properties"]["schema_version"]["const"],
        GATE_RESULT_SCHEMA_VERSION
    );
}

/// Every list of names in the schema, by definition and property.
fn name_lists(node: &Value, key: &str, lists: &mut BTreeMap<String, Vec<String>>) {
    let mut add = |name: &str| {
        lists
            .entry(key.to_string())
            .or_default()
            .push(name.to_string());
    };
    if let Some(name) = node.get("const").and_then(Value::as_str) {
        add(name);
    }
    for name in node
        .get("enum")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        add(name.as_str().expect("the schema enumerates names only"));
    }
    match node {
        Value::Array(items) => items.iter().for_each(|item| name_lists(item, key, lists)),
        Value::Object(fields) => {
            for (field, child) in fields {
                match field.as_str() {
                    "const" | "enum" => {}
                    "$defs" => {
                        for (name, definition) in child.as_object().unwrap() {
                            name_lists(definition, name, lists);
                        }
                    }
                    "properties" => {
                        for (name, property) in child.as_object().unwrap() {
                            name_lists(property, &format!("{key}.{name}"), lists);
                        }
                    }
                    _ => name_lists(child, key, lists),
                }
            }
        }
        _ => {}
    }
}

/// The names v1 published. The drift test makes a new name update the schema;
/// this makes a removed or renamed one visible, which is not additive.
#[test]
fn the_schema_keeps_every_published_name() {
    let mut actual = BTreeMap::new();
    name_lists(&committed_schema(), "GateResult", &mut actual);
    let published: &[(&str, &[&str])] = &[
        (
            "Check.status",
            &["passed", "failed", "not_evaluated", "not_applicable"],
        ),
        (
            "CheckCode",
            &[
                "min_rows",
                "min_quality_score",
                "min_dimension_score",
                "max_null_percentage",
                "max_null_count",
                "max_invalid_percentage",
                "max_invalid_count",
                "max_duplicate_rows",
                "unique_column",
                "unique_key",
                "max_date_age",
                "max_date_gap",
                "min_value",
                "max_value",
                "column_type",
                "allowed_values",
                "require_metric",
                "max_quality_score_drop",
                "max_dimension_score_drop",
                "max_row_count_drop",
                "max_row_count_growth",
                "max_null_percentage_increase",
                "max_null_count_increase",
                "forbid_value_changes",
                "forbid_new_values",
                "forbid_date_regression",
                "forbid_date_format_changes",
                "max_date_lag_increase",
                "max_unchanged_days",
                "max_distinct_drop",
                "max_mean_change",
                "require_column",
                "exact_columns",
                "forbid_removed_column",
                "forbid_added_column",
                "forbid_finding",
                "groups_listed",
                "require_group",
                "forbid_removed_group",
                "exclude_group",
                "override_group",
            ],
        ),
        (
            "Diagnostic.data_type.a",
            &[
                "string",
                "identifier",
                "integer",
                "float",
                "date",
                "boolean",
                "nested",
            ],
        ),
        (
            "Diagnostic.data_type.b",
            &[
                "string",
                "identifier",
                "integer",
                "float",
                "date",
                "boolean",
                "nested",
            ],
        ),
        (
            "Diagnostic.reason",
            &["setting_changed", "setting_unrecorded"],
        ),
        (
            "DiagnosticCode",
            &[
                "column_added",
                "column_removed",
                "column_type_changed",
                "column_all_null",
            ],
        ),
        ("Evidence.coverage", &["complete", "incomplete"]),
        (
            "EvidenceGap",
            &[
                "truncated",
                "sampled",
                "records_skipped",
                "quality_sampled",
                "coverage_unrecorded",
            ],
        ),
        (
            "Expectation.comparison",
            &[
                "at_least",
                "at_most",
                "is_type",
                "analyzed",
                "change_at_least",
                "change_at_most",
                "relative_change_at_least",
                "relative_change_at_most",
                "relative_change_within",
                "present",
                "absent",
                "in_baseline",
                "unchanged",
                "in_allowed_set",
            ],
        ),
        (
            "FindingCode",
            &[
                "all_null",
                "ambiguous_dot_grouping",
                "constant_column",
                "delimiter_ambiguous",
                "duplicate_rows",
                "future_dates",
                "header_not_split",
                "key_duplicates",
                "locale_numbers",
                "mixed_types",
                "nested_records",
                "null_heavy",
                "numeric_dates",
                "partial_scan",
                "ragged_rows",
                "records_skipped",
                "sensitive_pattern",
                "temporal_order_violations",
                "unterminated_quote",
            ],
        ),
        (
            "MetricValue",
            &[
                "string",
                "identifier",
                "integer",
                "float",
                "date",
                "boolean",
                "nested",
            ],
        ),
        (
            "NotEvaluated.reason",
            &[
                "quality_unavailable",
                "not_assessed",
                "column_not_profiled",
                "evidence_incomplete",
                "not_in_baseline",
                "approximate_count",
                "zero_baseline",
                "slash_order_conflict",
                "schema_changed",
                "dimensions_changed",
                "definition_not_comparable",
                "fingerprint_unavailable",
                "groups_unavailable",
                "group_key_conflict",
                "setting_changed",
                "setting_unrecorded",
                "finding_not_evaluated",
            ],
        ),
        ("PolicyScope", &["full_source", "observed"]),
        (
            "QualityDimension",
            &[
                "completeness",
                "consistency",
                "uniqueness",
                "accuracy",
                "timeliness",
                "validity",
                "precision",
            ],
        ),
        ("Severity", &["warning", "info"]),
        ("TimelinessClockRule", &["fixed", "rolling"]),
        (
            "UnevaluatedRule.reason",
            &[
                "quality_unavailable",
                "not_assessed",
                "estimated",
                "sampled",
                "unrecorded",
                "not_computed",
                "no_values",
            ],
        ),
        ("Verdict", &["pass", "fail", "inconclusive"]),
    ];
    let published: BTreeMap<String, Vec<String>> = published
        .iter()
        .map(|(key, names)| {
            let names = names.iter().map(|name| name.to_string()).collect();
            (key.to_string(), names)
        })
        .collect();
    assert_eq!(actual, published);
}

/// The schema spells type names from `DataType::ALL`, which nothing else ties
/// to the enum. The report schema derives its variants.
#[test]
fn the_schema_lists_every_data_type() {
    let report = dataprof_runtime::profile_report_schema_document();
    let mut derived: Vec<String> = report["$defs"]["DataType"]["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .map(|variant| variant["const"].as_str().unwrap().to_lowercase())
        .collect();
    let mut listed: Vec<String> = DataType::ALL
        .iter()
        .map(|data_type| data_type.name().to_string())
        .collect();
    derived.sort();
    listed.sort();
    assert_eq!(listed, derived);
}

#[test]
fn the_shared_fixture_documents_validate() {
    let fixture: Value =
        serde_json::from_str(include_str!("../fixtures/quality_gate_parity.json")).unwrap();
    let mut wrong = Vec::new();
    for case in fixture["cases"].as_array().unwrap() {
        // The parity test compares provenance on its own, so the fixture's
        // documents leave it out.
        let mut document = case["expected"].clone();
        document["generator"] = Value::Null;
        document["source_identity"] = Value::Null;
        for error in errors(&document) {
            wrong.push(format!("{}: {error}", case["name"]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn results_with_and_without_a_baseline_validate() {
    let base = profile(BASE);
    let next = profile(NEXT);
    let side = ReportSide::from_report(&base);
    let results = [
        (
            "pass",
            Verdict::Pass,
            QualityPolicy::new().min_rows(1).evaluate(&base).unwrap(),
        ),
        (
            "fail",
            Verdict::Fail,
            QualityPolicy::new().min_rows(100).evaluate(&base).unwrap(),
        ),
        (
            "inconclusive",
            Verdict::Inconclusive,
            QualityPolicy::new()
                .max_null_count("absent", 0)
                .evaluate(&base)
                .unwrap(),
        ),
        (
            "baseline pass",
            Verdict::Pass,
            baseline_policy().evaluate_against(&base, &side).unwrap(),
        ),
        (
            "baseline fail",
            Verdict::Fail,
            baseline_policy().evaluate_against(&next, &side).unwrap(),
        ),
        (
            "baseline inconclusive",
            Verdict::Inconclusive,
            QualityPolicy::new()
                .max_null_count_increase("extra", 0)
                .evaluate_against(&next, &side)
                .unwrap(),
        ),
        (
            "first run",
            Verdict::Pass,
            baseline_policy().evaluate_first_run(&base).unwrap(),
        ),
    ];
    let mut wrong = Vec::new();
    for (name, verdict, result) in &results {
        assert_eq!(result.verdict, *verdict, "{name}: {result:#?}");
        assert_eq!(result.schema_version, GATE_RESULT_SCHEMA_VERSION, "{name}");
        for error in errors(&document(result)) {
            wrong.push(format!("{name}: {error}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // The baseline failure carries what the others do not.
    let failed = document(&results[4].2);
    assert!(
        failed["baseline"]["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic.get("data_type").is_some())
    );
    assert!(
        failed["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["key"].get("repeats").is_some())
    );
    assert_eq!(document(&results[6].2)["baseline_missing"], true);
    assert!(
        results[6]
            .2
            .checks
            .iter()
            .any(|check| check.status == CheckStatus::NotApplicable)
    );

    // Date-regression checks carry `MetricValue::Date` on observed and baseline.
    let date_base = profile("id,amount,d\n1,10,2026-06-05\n");
    let date_next = profile("id,amount,d\n1,10,2026-06-01\n");
    let date_result = QualityPolicy::new()
        .forbid_date_format_changes(["d"])
        .forbid_date_regression(["d"])
        .max_date_lag_increase("d", 2)
        .max_unchanged_days(2)
        .evaluate_against(&date_next, &ReportSide::from_report(&date_base))
        .unwrap();
    assert_eq!(date_result.verdict, Verdict::Fail);
    assert_eq!(errors(&document(&date_result)), Vec::<String>::new());
}

#[test]
fn malformed_documents_are_rejected_and_additive_fields_accepted() {
    let base = profile(BASE);
    let next = profile(NEXT);
    let valid = document(
        &baseline_policy()
            .evaluate_against(&next, &ReportSide::from_report(&base))
            .unwrap(),
    );
    assert_eq!(errors(&valid), Vec::<String>::new());

    let mut additive = valid.clone();
    additive["later"] = json!("field");
    additive["checks"][0]["later"] = json!({"nested": true});
    additive["baseline"]["diagnostics"][0]["later"] = json!(1);
    assert_eq!(errors(&additive), Vec::<String>::new());

    let set = |pointer: &str, value: Value| {
        let mut document = valid.clone();
        *document
            .pointer_mut(pointer)
            .unwrap_or_else(|| panic!("no {pointer}")) = value;
        document
    };
    let without = |pointer: &str, key: &str| {
        let mut document = valid.clone();
        document
            .pointer_mut(pointer)
            .and_then(Value::as_object_mut)
            .and_then(|object| object.remove(key))
            .unwrap_or_else(|| panic!("no {pointer}/{key}"));
        document
    };
    let mut unreasoned = valid.clone();
    unreasoned["checks"][0]["status"] = json!("not_evaluated");
    unreasoned["checks"][0]
        .as_object_mut()
        .unwrap()
        .remove("reason");
    let mut gapless = unreasoned.clone();
    gapless["checks"][0]["reason"] = json!("evidence_incomplete");
    let mut diagnostic = valid.clone();
    diagnostic["baseline"]["diagnostics"][0]["reason"] = json!("setting_changed");
    let mut null_column = valid.clone();
    null_column["checks"][0]["column"] = Value::Null;
    let mut false_missing = valid.clone();
    false_missing["baseline_missing"] = json!(false);
    let mut type_name = valid.clone();
    type_name["checks"][0]["observed"] = json!("varchar");

    let mut accepted = Vec::new();
    for (name, document) in [
        ("no version", without("", "schema_version")),
        ("a later version", set("/schema_version", json!(2))),
        ("an unknown verdict", set("/verdict", json!("maybe"))),
        ("an unknown code", set("/checks/0/code", json!("min_luck"))),
        ("an unknown scope", set("/checks/0/scope", json!("some"))),
        ("no status", without("/checks/0", "status")),
        ("no provenance key", without("", "generator")),
        ("not_evaluated without a reason", unreasoned),
        ("a reason without its gap", gapless),
        ("a diagnostic reason without its setting", diagnostic),
        ("a null column", null_column),
        ("baseline_missing false", false_missing),
        ("an unknown type name", type_name),
        (
            "incomplete evidence without a reason",
            set("/evidence", json!({"coverage": "incomplete"})),
        ),
        (
            "an unknown diagnostic",
            set("/baseline/diagnostics/0/code", json!("column_moved")),
        ),
    ] {
        if errors(&document).is_empty() {
            accepted.push(name);
        }
    }
    assert!(accepted.is_empty(), "accepted: {accepted:?}");
}
