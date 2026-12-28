//! The policy file loader (#1404).
//!
//! `docs/schema/quality-policy.v1.schema.json` is what a user's editor checks
//! a policy file against, so the loader has to know the same keys and words.
//! `python/tests/test_policy_schema_849.py` runs valid and invalid documents
//! through both; `quality_gate_parity.rs` compares the verdicts and messages
//! with the other entry points.

use std::collections::BTreeSet;
use std::path::Path;

use dataprof::{PolicyDocument, Profiler, Verdict};
use serde_json::{Value, json};

fn schema() -> Value {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/schema/quality-policy.v1.schema.json");
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

fn error(document: &Value) -> dataprof::PolicyDocumentError {
    PolicyDocument::from_json(document.to_string()).unwrap_err()
}

#[test]
fn the_loader_reads_exactly_the_schema_keys() {
    let schema = schema();
    let described: BTreeSet<&str> = schema["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let read = BTreeSet::from(dataprof_runtime::policy_document::POLICY_KEYS);
    assert_eq!(read, described);

    let group_rules: BTreeSet<&str> = schema["$defs"]["GroupRules"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        BTreeSet::from(dataprof_runtime::policy_document::GROUP_KEYS),
        group_rules
    );

    let mut override_rules: BTreeSet<&str> = schema["$defs"]["GroupOverride"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert!(override_rules.remove("group"));
    assert_eq!(
        BTreeSet::from(dataprof_runtime::policy_document::GROUP_RULE_KEYS),
        override_rules
    );

    // Each key has a reader of its own: no rule takes this value, so one that
    // loads was skipped.
    for key in described {
        assert_eq!(
            error(&json!({"min_rows": 1, key: {"a": {}}})).key(),
            Some(key)
        );
    }
}

#[test]
fn the_loader_takes_exactly_the_schema_words() {
    let schema = schema();
    let words = |name: &str| -> Vec<String> {
        serde_json::from_value(schema["$defs"][name]["enum"].clone()).unwrap()
    };
    type Document = fn(&str) -> Value;
    let cases: [(&str, Document); 5] = [
        ("PolicyScope", |w| json!({"min_rows": 1, "scope": w})),
        (
            "TimelinessClockRule",
            |w| json!({"min_rows": 1, "timeliness_clock": w}),
        ),
        ("QualityDimension", |w| json!({"require_metrics": [w]})),
        ("DataType", |w| json!({"column_types": {"c": w}})),
        ("FindingCode", |w| json!({"forbid_findings": [w]})),
    ];
    for (name, document) in cases {
        let words = words(name);
        for word in &words {
            PolicyDocument::from_json(document(word).to_string())
                .unwrap_or_else(|e| panic!("{name} {word}: {e}"));
        }
        // The refusal lists the words it takes, so none can be missing above.
        let message = error(&document("nonesuch")).to_string();
        let listed = [words.join(", "), format!("'{}'", words.join("', '"))];
        assert!(
            listed.iter().any(|words| message.contains(words)),
            "{name}: {message}"
        );
    }
}

#[test]
fn a_policy_file_gates_a_report_and_names_itself_in_errors() {
    let dir = tempfile::tempdir().unwrap();
    let orders = dir.path().join("orders.csv");
    std::fs::write(&orders, "id,amount\n1,10\n2,\n").unwrap();
    let policy = dir.path().join("quality-policy.json");

    std::fs::write(&policy, r#"{"max_null_count": {"id": 0, "*": 0}}"#).unwrap();
    let document = PolicyDocument::from_path(&policy).unwrap();
    let report = Profiler::new().analyze_file(&orders).unwrap();
    let result = document.evaluate(&report, None).unwrap();
    assert_eq!(result.verdict, Verdict::Fail);
    let failed: Vec<_> = result.violations().map(|c| c.column.as_deref()).collect();
    assert_eq!(failed, [Some("amount")]);

    std::fs::write(&policy, r#"{"min_rows": -1}"#).unwrap();
    let refused = PolicyDocument::from_path(&policy).unwrap_err();
    assert_eq!(refused.key(), Some("min_rows"));
    assert!(
        refused.to_string().starts_with(&format!(
            "policy file {}: min_rows must be",
            policy.display()
        )),
        "{refused}"
    );

    let missing = dir.path().join("missing.json");
    let refused = PolicyDocument::from_path(&missing).unwrap_err().to_string();
    assert!(
        refused.starts_with(&format!("cannot read policy file {}: ", missing.display())),
        "{refused}"
    );
}
