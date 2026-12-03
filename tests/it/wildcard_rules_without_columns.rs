//! A gate rule over every column leaves a check when there is no column (#1473).
//!
//! `python/tests/test_wildcard_rules_without_columns.py` is the Python twin.

use std::io::Write;

use dataprof::{
    CheckCode, CheckStatus, GateResult, PolicyScope, ProfileReport, Profiler, QualityPolicy,
    ReportSide, StopCondition, Verdict,
};

fn profile(suffix: &str, contents: &str, max_rows: Option<u64>) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    let mut profiler = Profiler::new();
    if let Some(rows) = max_rows {
        profiler = profiler.stop_when(StopCondition::MaxRows(rows));
    }
    profiler.analyze_file(file.path()).unwrap()
}

/// The status of each check, with the reason of one not evaluated.
fn outcome(result: &GateResult) -> Vec<(CheckCode, Option<String>, String)> {
    result
        .checks
        .iter()
        .map(|check| {
            let status = match &check.status {
                CheckStatus::Passed => "passed".to_string(),
                CheckStatus::Failed => "failed".to_string(),
                _ => {
                    let value = serde_json::to_value(check).unwrap();
                    format!("{} {}", value["reason"], value["gap"]).replace('"', "")
                }
            };
            (check.code, check.column.clone(), status)
        })
        .collect()
}

#[test]
fn null_rules_over_every_column_are_not_met_by_a_report_without_columns() {
    let mut wrong = Vec::new();
    for (label, report, reason) in [
        (
            "zero-byte csv",
            profile(".csv", "", None),
            "not_assessed null",
        ),
        (
            "empty jsonl",
            profile(".jsonl", "", None),
            "not_assessed null",
        ),
        (
            "keyless records",
            profile(".jsonl", "{}\n{}\n", None),
            "not_assessed null",
        ),
        (
            "capped before the first key",
            profile(".jsonl", "{}\n{\"a\": null}\n", Some(1)),
            "evidence_incomplete truncated",
        ),
    ] {
        for (code, policy) in [
            (
                CheckCode::MaxNullCount,
                QualityPolicy::new().max_null_count_any(0),
            ),
            (
                CheckCode::MaxNullPercentage,
                QualityPolicy::new().max_null_percentage_any(0.0),
            ),
        ] {
            let result = policy.evaluate(&report).unwrap();
            let expected = vec![(code, None, reason.to_string())];
            if result.verdict != Verdict::Inconclusive || outcome(&result) != expected {
                wrong.push(format!("[{label} {code}] {:?}", outcome(&result)));
            }
            // The observed scope has no column to decide on either.
            let observed = policy
                .scope(PolicyScope::Observed)
                .evaluate(&report)
                .unwrap();
            if observed.verdict != Verdict::Inconclusive
                || outcome(&observed)[0].2 != "not_assessed null"
            {
                wrong.push(format!(
                    "[{label} {code} observed] {:?}",
                    outcome(&observed)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_header_without_rows_keeps_one_check_per_column() {
    let report = profile(".csv", "id,amount\n", None);
    let count = QualityPolicy::new()
        .max_null_count_any(0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(count.verdict, Verdict::Pass);
    assert_eq!(count.checks.len(), 2);
    let share = QualityPolicy::new()
        .max_null_percentage_any(0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(share.verdict, Verdict::Inconclusive);
    assert_eq!(share.checks.len(), 2);
}

#[test]
fn change_rules_over_shared_columns_are_not_met_by_sharing_none() {
    let empty = profile(".csv", "", None);
    let data = profile(".csv", "a,b\n1,\n2,3\n", None);
    let renamed = profile(".csv", "c,d\n1,\n2,3\n", None);
    let capped = profile(".jsonl", "{}\n{\"a\": null}\n", Some(1));
    let rules = [
        (
            CheckCode::MaxNullPercentageIncrease,
            QualityPolicy::new().max_null_percentage_increase_any(0.0),
        ),
        (
            CheckCode::MaxNullCountIncrease,
            QualityPolicy::new().max_null_count_increase_any(0),
        ),
        (
            CheckCode::MaxDistinctDrop,
            QualityPolicy::new().max_distinct_drop_any(0.0),
        ),
    ];
    let mut wrong = Vec::new();
    for (label, report, baseline, reason) in [
        ("empty report", &empty, &data, "not_assessed null"),
        ("empty baseline", &data, &empty, "not_in_baseline null"),
        ("both empty", &empty, &empty, "not_assessed null"),
        ("renamed", &renamed, &data, "not_in_baseline null"),
        (
            "capped report",
            &capped,
            &data,
            "evidence_incomplete truncated",
        ),
        (
            "capped baseline",
            &data,
            &capped,
            "evidence_incomplete truncated",
        ),
    ] {
        for (code, policy) in &rules {
            let result = policy
                .evaluate_against(report, &ReportSide::from_report(baseline))
                .unwrap();
            let expected = vec![(*code, None, reason.to_string())];
            if result.verdict != Verdict::Inconclusive || outcome(&result) != expected {
                wrong.push(format!("[{label} {code}] {:?}", outcome(&result)));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn schema_rules_state_what_an_empty_column_set_means() {
    let empty = profile(".csv", "", None);
    let data = profile(".csv", "a,b\n1,2\n", None);
    let capped = profile(".jsonl", "{}\n{\"a\": null}\n", Some(1));
    let against = |policy: QualityPolicy, report, baseline| {
        outcome(
            &policy
                .evaluate_against(report, &ReportSide::from_report(baseline))
                .unwrap(),
        )
    };
    let removed = || QualityPolicy::new().forbid_removed_columns();
    let added = || QualityPolicy::new().forbid_added_columns();
    assert_eq!(
        against(removed(), &data, &empty),
        [(
            CheckCode::ForbidRemovedColumn,
            None,
            "not_in_baseline null".to_string()
        )]
    );
    assert_eq!(
        against(added(), &empty, &data),
        [(CheckCode::ForbidAddedColumn, None, "passed".to_string())]
    );
    assert_eq!(
        against(added(), &capped, &data),
        [(
            CheckCode::ForbidAddedColumn,
            None,
            "evidence_incomplete truncated".to_string()
        )]
    );
    assert_eq!(
        against(added().scope(PolicyScope::Observed), &capped, &data),
        [(CheckCode::ForbidAddedColumn, None, "passed".to_string())]
    );
}
