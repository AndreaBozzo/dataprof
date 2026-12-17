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
//!
//! `documents` and `invalid_documents` hold policy files as text (#1404). The
//! first load and reach one verdict with the same checks through Rust, Python
//! and `python -m dataprof.check`; the second are refused with one message.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use dataprof::{MetricPack, PolicyDocument, ProfileReport, Profiler, StopCondition};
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

/// Write the fixture's two inputs and name them as its cases do.
fn inputs(fixture: &Value, directory: &Path) -> HashMap<&'static str, PathBuf> {
    let paths = HashMap::from([
        ("orders", directory.join("orders.csv")),
        ("generated", directory.join("generated.csv")),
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
    paths
}

#[test]
fn rust_gate_matches_the_shared_fixture() {
    let fixture = fixture();
    let directory = tempfile::tempdir().expect("temp dir");
    let paths = inputs(&fixture, directory.path());

    let cases = fixture["cases"].as_array().expect("fixture has cases");
    assert!(!cases.is_empty(), "fixture states no case");

    for case in cases {
        let name = case["name"].as_str().expect("case has a name");
        let report = profile(&paths, &case["options"]);
        let result = PolicyDocument::from_json(case["policy"].to_string())
            .unwrap_or_else(|e| panic!("{name}: the policy does not load: {e}"))
            .evaluate(&report, None)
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

#[test]
fn rust_reaches_the_fixture_verdict_from_each_policy_file() {
    let fixture = fixture();
    let directory = tempfile::tempdir().expect("temp dir");
    let paths = inputs(&fixture, directory.path());
    let documents = fixture["documents"]
        .as_array()
        .expect("fixture has documents");
    assert!(!documents.is_empty(), "fixture states no document");

    for case in documents {
        let name = case["name"].as_str().expect("document has a name");
        let document = PolicyDocument::from_json(case["text"].as_str().expect("a policy file"))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        let report = Profiler::new()
            .unique_keys_from_policy(document.policy())
            .analyze_file(&paths["orders"])
            .expect("the fixture CSV profiles");
        let result = document.evaluate(&report, None).expect("evaluable");
        let result = serde_json::to_value(&result).expect("the result serializes");
        let checks: Vec<String> = result["checks"]
            .as_array()
            .expect("checks")
            .iter()
            .map(|check| {
                let text = |key: &str| check[key].as_str();
                let subject = text("column")
                    .or(text("dimension"))
                    .or(text("finding"))
                    .map(|subject| format!("[{subject}]"))
                    .unwrap_or_default();
                format!(
                    "{}{subject}: {}",
                    text("code").unwrap(),
                    text("status").unwrap()
                )
            })
            .collect();
        assert_eq!(
            serde_json::json!({"verdict": result["verdict"], "checks": checks}),
            case["expected"],
            "{name}"
        );
    }
}

#[test]
fn rust_refuses_each_invalid_policy_file_with_the_fixture_message() {
    let fixture = fixture();
    let documents = fixture["invalid_documents"]
        .as_array()
        .expect("fixture has invalid documents");
    assert!(!documents.is_empty(), "fixture states no invalid document");

    let mut wrong = Vec::new();
    for case in documents {
        let text = case["text"].as_str().expect("a policy file");
        match PolicyDocument::from_json(text) {
            Ok(_) => wrong.push(format!("{}: loaded", case["name"])),
            Err(error) => {
                let expected = case["error"].as_str().expect("an error");
                if error.key() != case["key"].as_str() || !error.to_string().ends_with(expected) {
                    wrong.push(format!("{}: {:?} {error}", case["name"], error.key()));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
