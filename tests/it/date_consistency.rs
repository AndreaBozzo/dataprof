//! A date column counts each failing value in one consistency component (#815).
//! Python twin: test_date_consistency.py.

use dataprof::{DataType, NaiveDate, Profiler, QualityDimension, QualityPolicy, ReportSide};
use serde_json::{Value, json};

use crate::month_name_dates::profile_routes;

fn iso_fixture() -> Vec<String> {
    let catalogue: Value =
        serde_json::from_str(include_str!("../fixtures/pattern_detection.json")).unwrap();
    serde_json::from_value(catalogue["complete_iso_datetime"][0]["values"].clone()).unwrap()
}

fn check_routes(
    values: &[&str],
    type_failures: usize,
    invalid: usize,
    valid_format_counts: Option<(usize, usize)>,
    expected_score: f64,
) {
    let mut wrong = Vec::new();
    for (route, report) in profile_routes(&[("event", values)], || {
        Profiler::new().reference_date(NaiveDate::from_ymd_opt(2026, 12, 31).unwrap())
    }) {
        let Ok(report) = report else {
            wrong.push(format!("[{route}]: {report:?}"));
            continue;
        };
        let column = &report.column_profiles[0];
        let quality = report.quality.as_ref().unwrap();
        let c = quality.metrics.consistency.as_ref().unwrap();
        let contributions = c.contributions.as_deref().unwrap();
        let counts = |component: &str| {
            contributions
                .iter()
                .find(|c| c.component == component && c.column.as_deref() == Some("event"))
                .map(|c| (c.checked, c.failing))
        };
        let score =
            serde_json::to_value(quality.scores()).unwrap()["dimension_scores"]["consistency"]
                .as_f64();
        let shaped = values.len() - type_failures;
        let format_violations = invalid + valid_format_counts.map_or(0, |(_, failing)| failing);
        if column.data_type != DataType::Date
            || column.invalid_count != Some(type_failures + invalid)
            || counts("type_mismatch") != Some((values.len(), type_failures))
            || counts("invalid_dates") != Some((shaped, invalid))
            || counts("mixed_date_formats") != valid_format_counts
            || c.format_violations != format_violations
            || c.encoding_issues != 0
            || score != Some(expected_score)
        {
            wrong.push(format!(
                "[{route}] event: {column:?}, score {score:?}, {c:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn malformed_iso_timestamps_fail_only_one_component() {
    let values = iso_fixture();
    let values: Vec<_> = values.iter().map(String::as_str).collect();
    check_routes(&values, 3, 2, None, 61.54);
}

#[test]
fn invalid_minority_format_does_not_fail_format_consistency() {
    let mut values = ["2026-01-02"; 10];
    values[9] = "99/99/2026";
    check_routes(&values, 0, 1, Some((9, 0)), 90.0);
}

#[test]
fn valid_minority_formats_and_non_date_punctuation_fail_once_each() {
    let mut values = ["2026-01-02"; 10];
    values[8] = "31/01/2026";
    values[9] = "bad.,\u{fffd}";
    check_routes(&values, 1, 0, Some((9, 1)), 80.0);
}

/// The change ships with `month_name_dates` and records no definition of its
/// own: against a baseline from the grammar before it, the `date_forms` step
/// holds the score rules over a date column and decides them over numbers.
#[test]
fn the_date_forms_step_holds_score_rules_over_date_columns() {
    let policy = QualityPolicy::new()
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .max_quality_score_drop(0.0);
    let mut wrong = Vec::new();
    for (values, held) in [(["2026-01-02", "2026-01-03"], true), (["3", "5"], false)] {
        let report = profile_routes(&[("event", &values)], Profiler::new)
            .into_iter()
            .next()
            .unwrap()
            .1
            .unwrap();
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["date_forms"] = json!("single_digit_dates");
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = policy.evaluate_against(&report, &baseline).unwrap();
        for check in &result.checks {
            let check = serde_json::to_value(check).unwrap();
            if held {
                if check["status"] != "not_evaluated" || check["definition"] != "date_forms" {
                    wrong.push(format!("{values:?}: {check}"));
                }
            } else if check["status"] != "passed" {
                wrong.push(format!("{values:?}: {check}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
