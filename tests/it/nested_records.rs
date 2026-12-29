//! A JSON document whose records sit under a key says so (#1513).
//!
//! `{"meta": {...}, "records": [{...}, ...]}` is one record under the JSON
//! grammar, so it profiled as one row, no finding was raised and a policy
//! passed on a table it never read. `execution.nested_records` records the
//! arrays of objects a document holds under its keys, and the `nested_records`
//! finding reads it.
//!
//! `python/tests/test_nested_records.py` is the Python twin.

use std::io::{Cursor, Write};

use dataprof::{
    EvidenceValue, FileFormat, FindingCode, NotEvaluatedReason, ProfileReport, Profiler,
    QualityPolicy, StopCondition, Verdict,
};
use serde_json::{Value, json};

/// `(label, document, arrays, largest as (pointer, records))`.
type Case = (
    &'static str,
    &'static str,
    usize,
    Option<(&'static str, usize)>,
);

fn documents() -> Vec<Case> {
    vec![
        (
            "wrapped",
            r#"{"meta": {"n": 2}, "records": [{"id": 1}, {"id": 2}]}"#,
            1,
            Some(("/records", 2)),
        ),
        (
            "deeper",
            r#"{"ok": true, "result": {"records": [{"id": 1}]}}"#,
            1,
            Some(("/result/records", 1)),
        ),
        (
            "the largest of several, not the first",
            r#"{"n": 1, "links": [{"a": 1}], "rows": [{"a": 1}, {"a": 2}], "x": [{"a": 1}, {"a": 2}]}"#,
            3,
            Some(("/rows", 2)),
        ),
        (
            "mixed elements count their objects",
            r#"{"n": 1, "rows": [{"a": 1}, null, 3, {"a": 2}]}"#,
            1,
            Some(("/rows", 2)),
        ),
        (
            "escaped keys",
            r#"{"n": 1, "a/b~c": [{"a": 1}]}"#,
            1,
            Some(("/a~1b~0c", 1)),
        ),
        (
            "pretty-printed",
            "{\n  \"n\": 1,\n  \"rows\": [\n    {\"a\": 1}\n  ]\n}\n",
            1,
            Some(("/rows", 1)),
        ),
        ("flat object", r#"{"id": 1, "v": 2.5}"#, 0, None),
        (
            "scalars in an array",
            r#"{"id": 1, "tags": ["a", "b"]}"#,
            0,
            None,
        ),
        ("empty array", r#"{"id": 1, "records": []}"#, 0, None),
        (
            "array inside an array",
            r#"{"id": 1, "rows": [[{"a": 1}]]}"#,
            0,
            None,
        ),
        ("empty object", "{}", 0, None),
        (
            "array of records, one of them nested",
            r#"[{"id": 1, "lines": [{"sku": 1}]}]"#,
            0,
            None,
        ),
    ]
}

fn routes(extension: &str, text: &str) -> Vec<(&'static str, ProfileReport)> {
    let format = match extension {
        "json" => FileFormat::Json,
        _ => FileFormat::Jsonl,
    };
    let mut file = tempfile::Builder::new()
        .suffix(&format!(".{extension}"))
        .tempfile()
        .unwrap();
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
    let from_file = Profiler::new().analyze_file(file.path()).unwrap();
    let from_reader = Profiler::new()
        .analyze_reader(
            Cursor::new(text.as_bytes().to_vec()),
            format.clone(),
            "stream",
        )
        .unwrap();
    let from_bytes = Profiler::new()
        .analyze_bytes(text.as_bytes().to_vec(), format, "buffer")
        .unwrap();
    let reloaded = serde_json::from_str(&from_file.to_json().unwrap()).unwrap();
    vec![
        ("file", from_file),
        ("reader", from_reader),
        ("bytes", from_bytes),
        ("reloaded", reloaded),
    ]
}

fn verdict(report: &ProfileReport) -> Verdict {
    QualityPolicy::new()
        .forbid_findings([FindingCode::NestedRecords])
        .evaluate(report)
        .unwrap()
        .verdict
}

#[test]
fn a_document_names_the_records_it_holds_under_a_key_on_every_route() {
    let mut wrong = Vec::new();
    for (label, text, arrays, largest) in documents() {
        for (route, report) in routes("json", text) {
            let nested = report.execution.nested_records.as_ref();
            let seen = nested.map(|nested| {
                let largest = nested.largest.as_ref();
                (
                    nested.arrays,
                    largest.map(|array| (array.pointer.as_str(), array.records)),
                )
            });
            if seen != Some((arrays, largest)) {
                wrong.push(format!("{label}, {route}: {seen:?}"));
            }
            let expected = if arrays > 0 {
                Verdict::Fail
            } else {
                Verdict::Pass
            };
            if verdict(&report) != expected {
                wrong.push(format!("{label}, {route}: verdict {:?}", verdict(&report)));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_finding_carries_where_the_records_are() {
    let (_, report) = routes("json", documents()[0].1).remove(0);
    let result = report.findings();
    let finding = result
        .findings
        .iter()
        .find(|finding| finding.code == FindingCode::NestedRecords)
        .expect("the wrapped document is reported");
    let evidence: Vec<_> = finding
        .evidence
        .iter()
        .map(|(name, value)| (name.as_str(), value.clone()))
        .collect();
    assert_eq!(
        evidence,
        [
            ("arrays", EvidenceValue::Count(1)),
            ("pointer", EvidenceValue::Text("/records".into())),
            ("records", EvidenceValue::Count(2)),
            ("rows_processed", EvidenceValue::Count(1)),
        ]
    );
}

#[test]
fn bytes_read_as_columns_are_a_table_unless_one_key_holds_every_record() {
    let bytes = |text: &str| {
        Profiler::new()
            .analyze_bytes(text.as_bytes().to_vec(), FileFormat::Json, "buffer")
            .unwrap()
    };
    let columns = bytes(r#"{"id": [1, 2], "payload": [{"k": 1}, {"k": 2}]}"#);
    assert_eq!(columns.execution.rows_processed, 2);
    assert_eq!(verdict(&columns), Verdict::Pass);
    // One key: the objects became cells of one nested column, not rows.
    let wrapped = bytes(r#"{"records": [{"k": 1}, {"k": 2}]}"#);
    assert_eq!(wrapped.execution.columns_detected, 1);
    assert_eq!(verdict(&wrapped), Verdict::Fail);
}

#[test]
fn the_rule_does_not_apply_outside_a_json_document() {
    // One JSONL line is a one-row table whose record may hold a list.
    for (route, report) in routes("jsonl", "{\"id\": 1, \"lines\": [{\"sku\": 1}]}\n") {
        assert_eq!(report.execution.nested_records, None, "{route}");
        assert_eq!(verdict(&report), Verdict::Pass, "{route}");
    }
}

#[test]
fn a_json_report_that_does_not_record_it_is_inconclusive() {
    let (_, report) = routes("json", documents()[0].1).remove(0);
    let mut document: Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    assert_eq!(
        document["execution"]["nested_records"],
        json!({"arrays": 1, "largest": {"pointer": "/records", "records": 2}})
    );
    document["execution"]
        .as_object_mut()
        .unwrap()
        .remove("nested_records");
    let older: ProfileReport = serde_json::from_value(document).unwrap();
    assert_eq!(verdict(&older), Verdict::Inconclusive);
    assert!(older.findings().not_evaluated.iter().any(|rule| {
        rule.code == FindingCode::NestedRecords && rule.reason == NotEvaluatedReason::Unrecorded
    }));
}

#[test]
fn a_count_that_disagrees_with_the_largest_array_is_refused() {
    let (_, report) = routes("json", documents()[0].1).remove(0);
    let document: Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    let load = |nested: Value| {
        let mut document = document.clone();
        document["execution"]["nested_records"] = nested;
        serde_json::from_value::<ProfileReport>(document)
    };
    let largest = json!({"pointer": "/records", "records": 2});
    for nested in [
        json!({"arrays": 1}),
        json!({"arrays": 1, "largest": null}),
        json!({"arrays": 0, "largest": largest}),
    ] {
        let error = load(nested.clone()).expect_err(&nested.to_string());
        assert!(error.to_string().contains("`largest`"), "{error}");
    }
    assert_eq!(verdict(&load(json!({"arrays": 0})).unwrap()), Verdict::Pass);
}

#[test]
fn a_row_cap_does_not_hide_the_records() {
    let mut file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
    file.write_all(documents()[0].1.as_bytes()).unwrap();
    let capped = |rows| {
        Profiler::new()
            .stop_when(StopCondition::MaxRows(rows))
            .analyze_file(file.path())
            .unwrap()
    };
    assert_eq!(verdict(&capped(1)), Verdict::Fail);
    // Under a cap of zero the document is not read, so nothing is known.
    let unread = capped(0);
    assert_eq!(unread.execution.nested_records, None);
    assert_eq!(verdict(&unread), Verdict::Inconclusive);
}
