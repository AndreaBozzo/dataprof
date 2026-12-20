use std::io::Write;

use dataprof::{NaiveDate, ProfileReport, Profiler, QualityDimension, QualityPolicy, ReportSide};
use serde_json::{Value, json};

const CSV: &str = include_str!("../fixtures/baseline_date_forms_upgrade/baseline-date-forms.csv");
const CANONICAL: &str = include_str!(
    "../fixtures/baseline_date_forms_upgrade/baseline-date-forms-0.15.1.canonical.report.json"
);
const FLAT: &str = include_str!(
    "../fixtures/baseline_date_forms_upgrade/baseline-date-forms-0.15.1.flat.report.json"
);
const UNAFFECTED: [&str; 5] = ["active", "quantity", "amount", "city", "iso"];
const REACHABLE: [&str; 4] = ["compact8", "ym", "two_digit", "compact10"];

fn baselines() -> [(&'static str, ReportSide); 2] {
    let canonical: ProfileReport = serde_json::from_str(CANONICAL).unwrap();
    [
        ("canonical", ReportSide::from_report(&canonical)),
        ("flat", ReportSide::from_summary_json(FLAT).unwrap()),
    ]
}

fn profile(csv: &str) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(csv.as_bytes()).unwrap();
    Profiler::new()
        .reference_date(NaiveDate::from_ymd_opt(2026, 12, 19).unwrap())
        .analyze_file(file.path())
        .unwrap()
}

fn checks(policy: &QualityPolicy, report: &ProfileReport, baseline: &ReportSide) -> Vec<Value> {
    let result = policy.evaluate_against(report, baseline).unwrap();
    serde_json::to_value(result).unwrap()["checks"]
        .as_array()
        .unwrap()
        .clone()
}

fn check_status(
    wrong: &mut Vec<String>,
    label: &str,
    checks: &[Value],
    rule: &str,
    subject: Option<(&str, &str)>,
    status: &str,
    reason: Value,
) {
    let actual = checks
        .iter()
        .find(|check| {
            check["code"] == rule && subject.is_none_or(|(field, name)| check[field] == name)
        })
        .map(|check| (&check["status"], &check["reason"], &check["definition"]));
    match actual {
        Some((got_status, got_reason, got_definition))
            if got_status == status
                && *got_reason == reason["reason"]
                && *got_definition == reason["definition"] => {}
        _ => wrong.push(format!(
            "{label}/{rule}/{subject:?}: got {actual:?}, expected {status} {reason}"
        )),
    }
}

fn date_forms_reason() -> Value {
    json!({"reason": "definition_not_comparable", "definition": "date_forms"})
}

#[test]
fn fingerprints_compare_only_unaffected_columns() {
    let identical = profile(CSV);
    let changed = profile(concat!(
        "active,quantity,compact8,amount,city,iso,ym,two_digit,compact10\n",
        "false,3,20260110,3.25,Bonn,2026-01-12,2026-01,15/03/26,2026011012\n",
        "false,4,20260199,4.50,Lima,2026-01-13,2026-02,16/04/26,2026011112\n",
    ));
    let policy = QualityPolicy::new().forbid_value_changes(UNAFFECTED.into_iter().chain(REACHABLE));
    let mut wrong = Vec::new();
    for (form, baseline) in baselines() {
        let safe = QualityPolicy::new()
            .forbid_value_changes(["active", "quantity"])
            .evaluate_against(&identical, &baseline)
            .unwrap();
        if safe.verdict != dataprof::Verdict::Pass {
            wrong.push(format!("{form}/active + quantity: {:?}", safe.verdict));
        }
        for (case, current, expected) in [
            ("identical", &identical, "passed"),
            ("changed", &changed, "failed"),
        ] {
            let label = format!("{form}/{case}");
            let checks = checks(&policy, current, &baseline);
            for name in UNAFFECTED.into_iter().chain(REACHABLE) {
                let (status, reason) = if REACHABLE.contains(&name) {
                    ("not_evaluated", date_forms_reason())
                } else {
                    (expected, Value::Null)
                };
                check_status(
                    &mut wrong,
                    &label,
                    &checks,
                    "forbid_value_changes",
                    Some(("column", name)),
                    status,
                    reason,
                );
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn other_date_forms_baseline_rules() {
    let current = profile(CSV);
    let mut lines = CSV.lines();
    let header = lines.next().unwrap();
    let rows = lines.rev().collect::<Vec<_>>().join("\n");
    let reordered = profile(&format!("{header}\n{rows}\n"));
    let changed = profile(&CSV.replacen("true,1,", "true,3,", 1));
    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .max_dimension_score_drop(QualityDimension::Timeliness, 0.0)
        .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0)
        .forbid_date_regression(["iso", "ym"])
        .max_date_lag_increase("iso", 0)
        .max_date_lag_increase("ym", 0)
        .max_unchanged_days(0);
    let mut wrong = Vec::new();
    for (form, baseline) in baselines() {
        let identical = checks(&policy, &current, &baseline);
        for (code, subject, status, reason) in [
            (
                "max_quality_score_drop",
                None,
                "not_evaluated",
                date_forms_reason(),
            ),
            (
                "max_dimension_score_drop",
                Some(("dimension", "consistency")),
                "not_evaluated",
                date_forms_reason(),
            ),
            (
                "max_dimension_score_drop",
                Some(("dimension", "timeliness")),
                "not_evaluated",
                date_forms_reason(),
            ),
            (
                "max_dimension_score_drop",
                Some(("dimension", "uniqueness")),
                "passed",
                Value::Null,
            ),
            (
                "forbid_date_regression",
                Some(("column", "iso")),
                "not_evaluated",
                if form == "canonical" {
                    date_forms_reason()
                } else {
                    json!({"reason": "not_in_baseline"})
                },
            ),
            (
                "forbid_date_regression",
                Some(("column", "ym")),
                "not_evaluated",
                json!({"reason": "not_in_baseline"}),
            ),
            (
                "max_date_lag_increase",
                Some(("column", "iso")),
                "not_evaluated",
                json!({"reason": "not_in_baseline"}),
            ),
            (
                "max_date_lag_increase",
                Some(("column", "ym")),
                "not_evaluated",
                json!({"reason": "not_in_baseline"}),
            ),
        ] {
            check_status(&mut wrong, form, &identical, code, subject, status, reason);
        }
        for (scenario, report, status, reason) in [
            (
                "reordered",
                &reordered,
                "not_evaluated",
                date_forms_reason(),
            ),
            ("quantity changed", &changed, "passed", Value::Null),
        ] {
            check_status(
                &mut wrong,
                &format!("{form}/{scenario}"),
                &checks(&policy, report, &baseline),
                "max_unchanged_days",
                None,
                status,
                reason,
            );
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn unrecorded_grammar_still_blocks_fingerprint_comparisons() {
    let mut canonical: ProfileReport = serde_json::from_str(CANONICAL).unwrap();
    canonical.metric_semantics.as_mut().unwrap().date_forms = None;
    let mut flat: Value = serde_json::from_str(FLAT).unwrap();
    flat["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("date_forms");
    let policy = QualityPolicy::new().forbid_value_changes(["active", "quantity"]);
    let current = profile(CSV);
    let mut wrong = Vec::new();
    for (form, baseline) in [
        ("canonical", ReportSide::from_report(&canonical)),
        (
            "flat",
            ReportSide::from_summary_json(&flat.to_string()).unwrap(),
        ),
    ] {
        let checks = checks(&policy, &current, &baseline);
        for name in ["active", "quantity"] {
            check_status(
                &mut wrong,
                form,
                &checks,
                "forbid_value_changes",
                Some(("column", name)),
                "not_evaluated",
                date_forms_reason(),
            );
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
