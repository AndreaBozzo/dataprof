//! Exact column set gate rule without a baseline (#1675).
//!
//! `python/tests/test_exact_columns.py` is the Python twin.

use std::io::Write;

use dataprof::{
    CheckCode, Expectation, GateResult, GroupPolicy, PolicyDocument, PolicyError, PolicyScope,
    ProfileReport, Profiler, QualityPolicy, ReportSide, StopCondition, Verdict,
};
use serde_json::json;

fn file(suffix: &str, contents: &[u8]) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents).unwrap();
    file
}

fn profile(
    file: &tempfile::NamedTempFile,
    configure: impl FnOnce(Profiler) -> Profiler,
) -> ProfileReport {
    configure(Profiler::new())
        .analyze_file(file.path())
        .unwrap()
}

fn names(values: &[&str]) -> Vec<String> {
    values.iter().map(|name| (*name).to_string()).collect()
}

/// `(code, column, expected_comparison, outcome)` per check.
fn summary(result: &GateResult) -> Vec<(CheckCode, String, String, String)> {
    result
        .checks
        .iter()
        .map(|check| {
            let document = serde_json::to_value(check).unwrap();
            let text = |key: &str| document[key].as_str().unwrap_or_default().to_string();
            let comparison = document["expected"]["comparison"]
                .as_str()
                .unwrap_or_default()
                .to_string();
            let outcome = match text("status").as_str() {
                "not_evaluated" => match text("reason").as_str() {
                    reason @ ("setting_changed" | "setting_unrecorded") => {
                        format!("{reason}:{}", text("setting"))
                    }
                    "evidence_incomplete" => format!("evidence_incomplete:{}", text("gap")),
                    reason => reason.to_string(),
                },
                status => status.to_string(),
            };
            (
                check.code,
                check.column.clone().unwrap_or_default(),
                comparison,
                outcome,
            )
        })
        .collect()
}

fn row(
    code: CheckCode,
    column: &str,
    expected: &str,
    outcome: &str,
) -> (CheckCode, String, String, String) {
    (
        code,
        column.to_string(),
        expected.to_string(),
        outcome.to_string(),
    )
}

fn without_settings(report: &ProfileReport) -> ProfileReport {
    let mut document = serde_json::to_value(report).unwrap();
    document
        .as_object_mut()
        .unwrap()
        .remove("analysis_settings");
    serde_json::from_value(document).unwrap()
}

const ISSUE_CSV: &[u8] = b"order_id,amount,coupon_code\n1,5,X\n";

#[test]
fn issue_example_fails_on_extra_column_and_passes_when_listed() {
    let report = profile(&file(".csv", ISSUE_CSV), |p| p);

    let failed = QualityPolicy::new()
        .exact_columns(["order_id", "amount"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(failed.verdict, Verdict::Fail);
    assert_eq!(
        summary(&failed),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
        ]
    );
    let violations: Vec<_> = failed.violations().collect();
    assert_eq!(violations.len(), 1);
    assert_eq!(violations[0].column.as_deref(), Some("coupon_code"));
    assert_eq!(violations[0].expected, Expectation::Absent);

    // Order is not part of the rule.
    let passed = QualityPolicy::new()
        .exact_columns(["coupon_code", "amount", "order_id"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(passed.verdict, Verdict::Pass);
    assert_eq!(
        summary(&passed),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "coupon_code", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
        ]
    );
}

#[test]
fn missing_and_extra_columns_are_each_reported_in_stable_name_order() {
    let report = profile(&file(".csv", b"z_extra,a_extra,keep\n1,2,3\n"), |p| p);
    let result = QualityPolicy::new()
        .exact_columns(["m_miss", "keep", "a_miss"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Fail);
    assert_eq!(
        summary(&result),
        [
            row(CheckCode::ExactColumns, "a_miss", "present", "failed"),
            row(CheckCode::ExactColumns, "keep", "present", "passed"),
            row(CheckCode::ExactColumns, "m_miss", "present", "failed"),
            row(CheckCode::ExactColumns, "a_extra", "absent", "failed"),
            row(CheckCode::ExactColumns, "z_extra", "absent", "failed"),
        ]
    );

    // Literal comparison, matching require_columns: case and surrounding spaces matter.
    let exact_case = QualityPolicy::new()
        .exact_columns(["Keep", "a_extra", "z_extra"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(exact_case.verdict, Verdict::Fail);
    let failed_cols: Vec<_> = exact_case
        .violations()
        .map(|c| (c.column.as_deref(), c.expected))
        .collect();
    assert_eq!(
        failed_cols,
        [
            (Some("Keep"), Expectation::Present),
            (Some("keep"), Expectation::Absent),
        ]
    );
}

#[test]
fn undeclared_columns_on_a_capped_source_never_pass_but_witnessed_extras_fail() {
    let records = file(".jsonl", b"{\"id\": 1}\n{\"id\": 2, \"price\": 9}\n");
    let capped = profile(&records, |p| p.stop_when(StopCondition::MaxRows(1)));

    // Only `id` was read; unread records hold `price`, so matching `["id"]` must be inconclusive.
    let matching_read = QualityPolicy::new()
        .exact_columns(["id"])
        .evaluate(&capped)
        .unwrap();
    assert_eq!(matching_read.verdict, Verdict::Inconclusive);
    assert_eq!(
        summary(&matching_read),
        [
            row(CheckCode::ExactColumns, "id", "present", "passed"),
            row(
                CheckCode::ExactColumns,
                "",
                "absent",
                "evidence_incomplete:truncated"
            ),
        ]
    );

    // `price` wasn't in the first record, but unread records may (and do) hold it.
    let missing_read = QualityPolicy::new()
        .exact_columns(["id", "price"])
        .evaluate(&capped)
        .unwrap();
    assert_eq!(missing_read.verdict, Verdict::Inconclusive);
    assert_eq!(
        summary(&missing_read),
        [
            row(CheckCode::ExactColumns, "id", "present", "passed"),
            row(
                CheckCode::ExactColumns,
                "price",
                "present",
                "evidence_incomplete:truncated"
            ),
            row(
                CheckCode::ExactColumns,
                "",
                "absent",
                "evidence_incomplete:truncated"
            ),
        ]
    );

    // An extra column already witnessed in the first record cannot be retracted by more rows.
    let extra_early = file(
        ".jsonl",
        b"{\"id\": 1, \"coupon_code\": \"X\"}\n{\"id\": 2, \"price\": 9}\n",
    );
    let capped_extra = profile(&extra_early, |p| p.stop_when(StopCondition::MaxRows(1)));
    let witnessed = QualityPolicy::new()
        .exact_columns(["id", "price"])
        .evaluate(&capped_extra)
        .unwrap();
    assert_eq!(witnessed.verdict, Verdict::Fail);
    assert_eq!(
        summary(&witnessed),
        [
            row(CheckCode::ExactColumns, "id", "present", "passed"),
            row(
                CheckCode::ExactColumns,
                "price",
                "present",
                "evidence_incomplete:truncated"
            ),
            row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
            row(
                CheckCode::ExactColumns,
                "",
                "absent",
                "evidence_incomplete:truncated"
            ),
        ]
    );

    // Under `observed` scope, the caller explicitly checks only the records read.
    let observed = QualityPolicy::new()
        .exact_columns(["id"])
        .scope(PolicyScope::Observed)
        .evaluate(&capped)
        .unwrap();
    assert_eq!(observed.verdict, Verdict::Pass);

    // A full read decides both ways.
    let full = profile(&records, |p| p);
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["id", "price"])
            .evaluate(&full)
            .unwrap()
            .verdict,
        Verdict::Pass
    );
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["id"])
            .evaluate(&full)
            .unwrap()
            .verdict,
        Verdict::Fail
    );

    // A capped CSV header still declares all columns.
    let csv_capped = profile(&file(".csv", ISSUE_CSV), |p| {
        p.stop_when(StopCondition::MaxRows(1))
    });
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["order_id", "amount"])
            .evaluate(&csv_capped)
            .unwrap()
            .verdict,
        Verdict::Fail
    );
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["order_id", "amount", "coupon_code"])
            .evaluate(&csv_capped)
            .unwrap()
            .verdict,
        Verdict::Pass
    );
}

#[test]
fn a_column_projection_is_never_silently_passed_as_the_whole_source() {
    let csv = file(".csv", ISSUE_CSV);
    let projected = profile(&csv, |p| p.columns(names(&["order_id", "amount"])));

    // Matching the projection must be inconclusive because `coupon_code` was left out.
    let same_as_projection = QualityPolicy::new()
        .exact_columns(["order_id", "amount"])
        .evaluate(&projected)
        .unwrap();
    assert_eq!(same_as_projection.verdict, Verdict::Inconclusive);
    assert_eq!(
        summary(&same_as_projection),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "", "absent", "column_not_profiled"),
        ]
    );

    // Declaring the unselected column leaves both that column and unprofiled extras undecided.
    let includes_unselected = QualityPolicy::new()
        .exact_columns(["order_id", "amount", "coupon_code"])
        .evaluate(&projected)
        .unwrap();
    assert_eq!(includes_unselected.verdict, Verdict::Inconclusive);
    assert_eq!(
        summary(&includes_unselected),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(
                CheckCode::ExactColumns,
                "coupon_code",
                "present",
                "column_not_profiled"
            ),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "", "absent", "column_not_profiled"),
        ]
    );

    // A projected column outside `exact_columns` is already witnessed as extra and fails.
    let witnessed_extra = QualityPolicy::new()
        .exact_columns(["order_id"])
        .evaluate(&projected)
        .unwrap();
    assert_eq!(witnessed_extra.verdict, Verdict::Fail);
    assert_eq!(
        summary(&witnessed_extra),
        [
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "amount", "absent", "failed"),
            row(CheckCode::ExactColumns, "", "absent", "column_not_profiled"),
        ]
    );

    // Without recorded selection settings, an exact match cannot pass either.
    let unrecorded = without_settings(&profile(&csv, |p| p));
    let unrecorded_result = QualityPolicy::new()
        .exact_columns(["order_id", "amount", "coupon_code"])
        .evaluate(&unrecorded)
        .unwrap();
    assert_eq!(unrecorded_result.verdict, Verdict::Inconclusive);
    assert_eq!(
        summary(&unrecorded_result).last().unwrap(),
        &row(
            CheckCode::ExactColumns,
            "",
            "absent",
            "setting_unrecorded:columns"
        )
    );
}

#[test]
fn empty_list_is_refused_and_duplicates_deduplicate() {
    let report = profile(&file(".csv", ISSUE_CSV), |p| p);
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(Vec::<String>::new())
            .validate(),
        Err(PolicyError::EmptyExactColumns)
    );
    assert_eq!(
        QualityPolicy::new()
            .min_rows(1)
            .exact_columns(Vec::<String>::new())
            .validate(),
        Err(PolicyError::EmptyExactColumns)
    );
    assert_eq!(
        PolicyDocument::from_json(r#"{"exact_columns": []}"#)
            .unwrap_err()
            .key(),
        Some("exact_columns")
    );
    assert_eq!(
        PolicyDocument::from_json(r#"{"min_rows": 1, "exact_columns": []}"#)
            .unwrap_err()
            .key(),
        Some("exact_columns")
    );
    assert_eq!(
        PolicyDocument::from_json(r#"{"exact_columns": [1]}"#)
            .unwrap_err()
            .key(),
        Some("exact_columns")
    );

    // Duplicate names in the list deduplicate cleanly into one check per name.
    let dedup = QualityPolicy::new()
        .exact_columns(["order_id", "order_id", "amount", "coupon_code", "amount"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(dedup.verdict, Verdict::Pass);
    assert_eq!(dedup.checks.len(), 3);
}

#[test]
fn combinations_with_require_columns_and_baseline_forbid_added_columns() {
    let with_coupon = profile(&file(".csv", ISSUE_CSV), |p| p);
    let without_coupon = profile(&file(".csv", b"order_id,amount\n1,5\n"), |p| p);

    // Contradictory require_columns + exact_columns fails either way.
    let contradictory = QualityPolicy::new()
        .require_columns(["coupon_code"])
        .exact_columns(["order_id", "amount"]);
    let res_without = contradictory.evaluate(&without_coupon).unwrap();
    assert_eq!(res_without.verdict, Verdict::Fail);
    assert_eq!(
        summary(&res_without),
        [
            row(CheckCode::RequireColumn, "coupon_code", "present", "failed"),
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
        ]
    );
    let res_with = contradictory.evaluate(&with_coupon).unwrap();
    assert_eq!(res_with.verdict, Verdict::Fail);
    assert_eq!(
        summary(&res_with),
        [
            row(CheckCode::RequireColumn, "coupon_code", "present", "passed"),
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
        ]
    );

    // Next to a baseline with forbid_added_columns: both evaluate independently.
    let both = QualityPolicy::new()
        .exact_columns(["order_id", "amount"])
        .forbid_added_columns();
    let against = both
        .evaluate_against(&with_coupon, &ReportSide::from_report(&without_coupon))
        .unwrap();
    assert_eq!(against.verdict, Verdict::Fail);
    assert_eq!(
        summary(&against),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
            row(
                CheckCode::ForbidAddedColumn,
                "order_id",
                "in_baseline",
                "passed"
            ),
            row(
                CheckCode::ForbidAddedColumn,
                "amount",
                "in_baseline",
                "passed"
            ),
            row(
                CheckCode::ForbidAddedColumn,
                "coupon_code",
                "in_baseline",
                "failed"
            ),
        ]
    );

    // On first run (missing baseline allowed), exact_columns still decides while
    // forbid_added_columns is not_applicable.
    let first_run = both.evaluate_first_run(&with_coupon).unwrap();
    assert_eq!(first_run.verdict, Verdict::Fail);
    assert_eq!(
        summary(&first_run),
        [
            row(CheckCode::ExactColumns, "amount", "present", "passed"),
            row(CheckCode::ExactColumns, "order_id", "present", "passed"),
            row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
            row(
                CheckCode::ForbidAddedColumn,
                "",
                "in_baseline",
                "not_applicable"
            ),
        ]
    );
}

#[test]
fn header_only_zero_rows_and_duplicate_headers() {
    let header_only = profile(&file(".csv", b"order_id,amount\n"), |p| p);
    assert_eq!(header_only.execution.rows_processed, 0);
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["order_id", "amount"])
            .evaluate(&header_only)
            .unwrap()
            .verdict,
        Verdict::Pass
    );
    assert_eq!(
        QualityPolicy::new()
            .exact_columns(["order_id"])
            .evaluate(&header_only)
            .unwrap()
            .verdict,
        Verdict::Fail
    );

    // A file with duplicate header names is rejected during profiling.
    let dup = file(".csv", b"order_id,amount,order_id\n1,5,2\n");
    let err = Profiler::new().analyze_file(dup.path()).unwrap_err();
    assert!(
        err.to_string().to_lowercase().contains("duplicate"),
        "{err}"
    );
}

#[test]
fn groups_refuses_exact_columns_while_top_level_works_with_group_by() {
    let inner =
        QualityPolicy::new().groups(GroupPolicy::new(QualityPolicy::new().exact_columns(["id"])));
    assert!(matches!(
        inner.validate(),
        Err(PolicyError::NotAGroupRule {
            rule: "exact_columns",
            ..
        })
    ));
    let doc_err =
        PolicyDocument::from_json(r#"{"groups": {"exact_columns": ["id"]}}"#).unwrap_err();
    assert_eq!(doc_err.key(), Some("groups"));
    assert!(doc_err.to_string().contains("exact_columns"), "{doc_err}");

    let grouped = profile(
        &file(".csv", b"region,order_id,amount\nEU,1,10\nUS,2,20\n"),
        |p| p.group_by("region"),
    );
    let result = QualityPolicy::new()
        .exact_columns(["region", "order_id", "amount"])
        .groups(GroupPolicy::new(QualityPolicy::new().min_rows(1)))
        .evaluate(&grouped)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Pass);
}

#[test]
fn older_policy_file_loads_and_unknown_key_is_refused() {
    let report = profile(&file(".csv", ISSUE_CSV), |p| p);
    let legacy =
        PolicyDocument::from_json(r#"{"min_rows": 1, "require_columns": ["order_id"]}"#).unwrap();
    let result = legacy.evaluate(&report, None).unwrap();
    assert_eq!(result.verdict, Verdict::Pass);
    assert!(
        result
            .checks
            .iter()
            .all(|c| c.code != CheckCode::ExactColumns)
    );

    let unknown = PolicyDocument::from_json(r#"{"exact_column": ["order_id"]}"#).unwrap_err();
    assert!(
        unknown
            .to_string()
            .contains("unknown policy keys: exact_column"),
        "{unknown}"
    );

    // Policy document with exact_columns evaluates identically to Rust builder.
    let doc =
        PolicyDocument::from_json(json!({"exact_columns": ["order_id", "amount"]}).to_string())
            .unwrap();
    let from_doc = doc.evaluate(&report, None).unwrap();
    let from_builder = QualityPolicy::new()
        .exact_columns(["order_id", "amount"])
        .evaluate(&report)
        .unwrap();
    assert_eq!(
        serde_json::to_value(&from_doc).unwrap(),
        serde_json::to_value(&from_builder).unwrap()
    );
}

#[test]
fn csv_json_jsonl_and_parquet_agree_on_verdict_and_violations() {
    let csv = profile(&file(".csv", ISSUE_CSV), |p| p);
    let json_doc = profile(
        &file(
            ".json",
            br#"[{"order_id": 1, "amount": 5, "coupon_code": "X"}]"#,
        ),
        |p| p,
    );
    let jsonl = profile(
        &file(
            ".jsonl",
            br#"{"order_id": 1, "amount": 5, "coupon_code": "X"}"#,
        ),
        |p| p,
    );

    let mut reports = vec![("csv", csv), ("json", json_doc), ("jsonl", jsonl)];

    #[cfg(feature = "parquet")]
    {
        use arrow::array::{Int64Array, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
            Field::new("coupon_code", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![5])),
                Arc::new(StringArray::from(vec!["X"])),
            ],
        )
        .unwrap();
        let pq_file = tempfile::Builder::new()
            .suffix(".parquet")
            .tempfile()
            .unwrap();
        let mut writer = ArrowWriter::try_new(pq_file.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        reports.push(("parquet", profile(&pq_file, |p| p)));
    }

    let policy = QualityPolicy::new().exact_columns(["order_id", "missing"]);
    let expected = [
        row(CheckCode::ExactColumns, "missing", "present", "failed"),
        row(CheckCode::ExactColumns, "order_id", "present", "passed"),
        row(CheckCode::ExactColumns, "amount", "absent", "failed"),
        row(CheckCode::ExactColumns, "coupon_code", "absent", "failed"),
    ];
    for (label, report) in &reports {
        let result = policy.evaluate(report).unwrap();
        assert_eq!(result.verdict, Verdict::Fail, "{label}");
        assert_eq!(summary(&result), expected, "{label}");
    }
}
