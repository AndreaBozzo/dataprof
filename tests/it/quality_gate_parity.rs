//! The quality-gate contract, asserted against the shared fixture (#376).
//!
//! Rust and Python each evaluate a policy through their own code, and a gate
//! that disagreed between them would let the same dataset pass in one pipeline
//! and fail in the next. `tests/fixtures/quality_gate_parity.json` states one
//! CSV, a set of profiling options, a policy, and the exact result document
//! for each case; this file asserts the Rust evaluator against it and
//! `python/tests/test_quality_gate_parity.py` asserts the Python one against
//! the same file, so changing either implementation alone fails that layer's
//! test.
//!
//! The cases cover what the ticket's evidence section calls for: a complete
//! input, a capped one, unavailable metrics, projected columns, and a
//! conclusive violation witnessed under incomplete coverage. They also cover a
//! source read in full whose quality numbers still came from the bounded
//! reservoir, which is the one path where the scan and the metric disagree
//! about how much was seen.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use dataprof::{
    FindingCode, MetricPack, ProfileReport, Profiler, QualityDimension, QualityPolicy,
    StopCondition,
};
use serde_json::Value;

fn fixture() -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("quality_gate_parity.json");
    let text =
        fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
    serde_json::from_str(&text).expect("fixture is valid JSON")
}

fn strings(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .map(|item| item.as_str().expect("string entry").to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// The fixture's second input, stated as a rule rather than as bytes.
///
/// It has to exceed the quality reservoir (10,000 values per column) for the
/// sampled-metric cases to mean anything, which is too much CSV to commit.
/// Both layers build it from this same rule, so they profile the same file.
fn generated_csv(rows: u64) -> String {
    let mut csv = String::from("key,bucket\n");
    for n in 0..rows {
        csv.push_str(&format!("K-{n},{}\n", n % 7));
    }
    csv
}

/// Build the profiler the case describes. The option names are the fixture's
/// own; each layer maps them onto its own spelling of the same request.
fn profile(paths: &HashMap<&str, PathBuf>, options: &Value) -> ProfileReport {
    let input = options
        .get("input")
        .and_then(Value::as_str)
        .unwrap_or("orders");
    let path = paths.get(input).expect("the fixture names a known input");
    let mut profiler = Profiler::new();
    if let Some(metrics) = options.get("metrics") {
        profiler = profiler.metric_packs(
            strings(Some(metrics))
                .iter()
                .map(|name| name.parse::<MetricPack>().expect("known metric pack"))
                .collect(),
        );
    }
    if let Some(columns) = options.get("columns") {
        profiler = profiler.columns(strings(Some(columns)));
    }
    if let Some(max_rows) = options.get("max_rows") {
        profiler = profiler.stop_when(StopCondition::MaxRows(
            max_rows.as_u64().expect("max_rows is a whole number"),
        ));
    }
    if let Some(limit) = options.get("duplicate_rows_exact_limit") {
        profiler = profiler.duplicate_rows_exact_limit(
            limit
                .as_u64()
                .expect("duplicate_rows_exact_limit is a whole number") as usize,
        );
    }
    profiler
        .analyze_file(path)
        .expect("the fixture CSV profiles")
}

fn policy_from(spec: &Value) -> QualityPolicy {
    let mut policy = QualityPolicy::new();
    if let Some(min) = spec.get("min_rows") {
        policy = policy.min_rows(min.as_u64().expect("a whole number") as usize);
    }
    if let Some(min) = spec.get("min_quality_score") {
        policy = policy.min_quality_score(min.as_f64().expect("a number"));
    }
    if let Some(scores) = spec.get("min_dimension_scores").and_then(Value::as_object) {
        for (dimension, min) in scores {
            policy = policy.min_dimension_score(
                dimension
                    .parse::<QualityDimension>()
                    .expect("known dimension"),
                min.as_f64().expect("a number"),
            );
        }
    }
    if let Some(limits) = spec.get("max_null_percentage").and_then(Value::as_object) {
        for (column, max) in limits {
            let max = max.as_f64().expect("a number");
            policy = if column == "*" {
                policy.max_null_percentage_any(max)
            } else {
                policy.max_null_percentage(column, max)
            };
        }
    }
    if let Some(limits) = spec.get("max_null_count").and_then(Value::as_object) {
        for (column, max) in limits {
            let max = max.as_u64().expect("a whole number") as usize;
            policy = if column == "*" {
                policy.max_null_count_any(max)
            } else {
                policy.max_null_count(column, max)
            };
        }
    }
    if let Some(max) = spec.get("max_duplicate_rows") {
        policy = policy.max_duplicate_rows(max.as_u64().expect("a whole number") as usize);
    }
    let unique = strings(spec.get("unique_columns"));
    if !unique.is_empty() {
        policy = policy.unique_columns(unique);
    }
    for metric in strings(spec.get("require_metrics")) {
        policy = match metric.as_str() {
            "quality" => policy.require_quality(),
            dimension => policy.require_dimension(dimension.parse().expect("known dimension")),
        };
    }
    let forbidden = strings(spec.get("forbid_findings"));
    if !forbidden.is_empty() {
        policy = policy.forbid_findings(
            forbidden
                .iter()
                .map(|code| code.parse::<FindingCode>().expect("known findings code")),
        );
    }
    if let Some(scope) = spec.get("scope").and_then(Value::as_str) {
        policy = policy.scope(scope.parse().expect("known scope"));
    }
    policy
}

#[test]
fn rust_gate_matches_the_shared_fixture() {
    let fixture = fixture();
    let directory = tempfile::tempdir().expect("temp dir");
    let paths = HashMap::from([
        ("orders", directory.path().join("orders.csv")),
        ("generated", directory.path().join("generated.csv")),
    ]);
    fs::write(
        &paths["orders"],
        fixture["csv"].as_str().expect("fixture carries the CSV"),
    )
    .expect("write the fixture CSV");
    fs::write(
        &paths["generated"],
        generated_csv(
            fixture["generated_rows"]
                .as_u64()
                .expect("fixture states the generated row count"),
        ),
    )
    .expect("write the generated CSV");

    let cases = fixture["cases"].as_array().expect("fixture has cases");
    assert!(!cases.is_empty(), "fixture states no case");

    for case in cases {
        let name = case["name"].as_str().expect("case has a name");
        let report = profile(&paths, &case["options"]);
        let result = policy_from(&case["policy"])
            .evaluate(&report)
            .unwrap_or_else(|e| panic!("{name}: policy is unevaluable: {e}"));

        let mut document = serde_json::to_value(&result).expect("the result serializes");
        // Provenance, compared on its own: the build differs between the two
        // sides of the parity check, and is no part of the decision (#1063).
        let object = document.as_object_mut().expect("the result is an object");
        assert_eq!(
            object.remove("generator"),
            Some(serde_json::to_value(&report.generator).unwrap()),
            "{name}: generator"
        );
        assert_eq!(
            object.remove("source_identity"),
            Some(serde_json::to_value(&report.source_identity).unwrap()),
            "{name}: source_identity"
        );
        assert_eq!(
            document,
            case["expected"],
            "{name}: {}",
            case["why"].as_str().unwrap_or_default()
        );
    }
}
