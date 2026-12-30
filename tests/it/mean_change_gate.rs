//! The baseline gate's rule on how far a numeric column's mean may move,
//! `max_mean_change` (#1703).
//!
//! `python/tests/test_mean_change_gate.py` is the Python twin.

use std::io::Write;

use dataprof::{
    CheckCode, CheckStatus, EvidenceGap, GateResult, NotEvaluated, PolicyError, PolicyScope,
    ProfileReport, Profiler, QualityPolicy, ReportSide, StopCondition, Verdict,
};
use serde_json::{Value, json};

fn file(suffix: &str, contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file
}

fn csv(values: &[&str]) -> ProfileReport {
    let rows: String = values
        .iter()
        .enumerate()
        .map(|(i, value)| format!("{i},{value}\n"))
        .collect();
    Profiler::new()
        .analyze_file(file(".csv", &format!("i,v\n{rows}")).path())
        .unwrap()
}

fn jsonl(values: &[&str]) -> ProfileReport {
    let rows: String = values
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let value = match *value {
                "" => "null".to_string(),
                number if number.parse::<f64>().is_ok() => number.to_string(),
                text => json!(text).to_string(),
            };
            format!("{{\"i\": {i}, \"v\": {value}}}\n")
        })
        .collect();
    Profiler::new()
        .analyze_file(file(".jsonl", &rows).path())
        .unwrap()
}

/// The live report, its canonical document read back, and its flat summary.
fn baselines(report: &ProfileReport) -> Vec<(&'static str, ReportSide)> {
    let document: ProfileReport =
        serde_json::from_str(&serde_json::to_string(report).unwrap()).unwrap();
    vec![
        ("live", ReportSide::from_report(report)),
        ("document", ReportSide::from_report(&document)),
        (
            "summary",
            ReportSide::from_summary_json(&report.summary_json().unwrap()).unwrap(),
        ),
    ]
}

fn limit(percent: f64) -> QualityPolicy {
    QualityPolicy::new().max_mean_change("v", percent)
}

fn against(policy: &QualityPolicy, report: &ProfileReport, baseline: &ProfileReport) -> GateResult {
    policy
        .evaluate_against(report, &ReportSide::from_report(baseline))
        .unwrap()
}

fn status(result: &GateResult) -> String {
    let [check] = &result.checks[..] else {
        panic!("one check, got {:#?}", result.checks)
    };
    assert_eq!(check.code, CheckCode::MaxMeanChange);
    match &check.status {
        CheckStatus::Passed => "passed".to_string(),
        CheckStatus::Failed => "failed".to_string(),
        CheckStatus::NotEvaluated(reason) => serde_json::to_value(reason).unwrap()["reason"]
            .as_str()
            .unwrap()
            .to_string(),
        other => panic!("unexpected status {other:?}"),
    }
}

/// `(case, before, after, percent, status)`.
type Case<'a> = (&'a str, &'a [&'a str], &'a [&'a str], f64, &'a str);

#[test]
fn a_mean_that_moved_too_far_fails_on_every_route_and_baseline_form() {
    let cases: [Case; 18] = [
        ("unchanged", &["10", "30"], &["10", "30"], 0.0, "passed"),
        (
            "fell too far",
            &["100", "100"],
            &["41", "42"],
            10.0,
            "failed",
        ),
        (
            "rose too far",
            &["100", "100"],
            &["111", "111"],
            10.0,
            "failed",
        ),
        (
            "at the limit down",
            &["100", "100"],
            &["90", "90"],
            10.0,
            "passed",
        ),
        (
            "at the limit up",
            &["100", "100"],
            &["110", "110"],
            10.0,
            "passed",
        ),
        // 0.1 to 0.09 is a little over 10% in f64 arithmetic.
        (
            "at the limit in decimals",
            &["0.1"],
            &["0.09"],
            10.0,
            "passed",
        ),
        (
            "just past in decimals",
            &["0.1"],
            &["0.0899"],
            10.0,
            "failed",
        ),
        ("negative means", &["-100"], &["-120"], 10.0, "failed"),
        ("negative means held", &["-100"], &["-110"], 10.0, "passed"),
        ("sign flip", &["10"], &["-10"], 199.0, "failed"),
        ("sign flip allowed", &["10"], &["-10"], 200.0, "passed"),
        ("growth over 100", &["10"], &["30"], 250.0, "passed"),
        ("zero to zero", &["-1", "1"], &["-5", "5"], 0.0, "passed"),
        (
            "zero to a value",
            &["-1", "1"],
            &["1", "2"],
            1e6,
            "zero_baseline",
        ),
        ("a value to zero", &["1", "2"], &["-1", "1"], 99.0, "failed"),
        (
            "nulls are not zeros",
            &["10", "10"],
            &["10", ""],
            0.0,
            "passed",
        ),
        (
            "all null now",
            &["10", "10"],
            &["", ""],
            10.0,
            "not_assessed",
        ),
        (
            "text before",
            &["a", "b"],
            &["1", "2"],
            10.0,
            "not_in_baseline",
        ),
    ];
    let mut wrong = Vec::new();
    for (route, profile) in [
        ("csv", csv as fn(&[&str]) -> ProfileReport),
        ("jsonl", jsonl),
    ] {
        for (case, before, after, percent, expected) in cases {
            let report = profile(after);
            for (form, side) in baselines(&profile(before)) {
                let got = status(&limit(percent).evaluate_against(&report, &side).unwrap());
                if got != expected {
                    wrong.push(format!("{route}/{form}/{case}: {got}, expected {expected}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn the_check_carries_both_means_and_the_change_compare_shows() {
    let (before, after) = (csv(&["800", "820"]), csv(&["330", "341"]));
    let result = against(&limit(12.345), &after, &before);
    assert_eq!(result.verdict, Verdict::Fail);
    let check = serde_json::to_value(&result.checks[0]).unwrap();
    assert_eq!(check["observed"], json!(335.5));
    assert_eq!(check["baseline"]["observed"], json!(810.0));
    assert_eq!(check["baseline"]["change"], json!(-58.58));
    assert_eq!(
        check["expected"],
        json!({"comparison": "relative_change_within", "value": 12.345})
    );
    assert_eq!(
        check["message"],
        "this column's mean fell more than allowed from the baseline"
    );

    // Shown as 10.0 and decided on 10.0001.
    let result = against(&limit(10.0), &csv(&["110000.1"]), &csv(&["100000"]));
    assert_eq!(status(&result), "failed");
    assert!(
        result.checks[0]
            .message
            .ends_with("rounded to two decimals"),
        "{}",
        result.checks[0].message
    );
}

/// A mean over the values that parsed says nothing about the rest.
#[test]
fn a_mean_that_left_values_out_is_not_assessed_on_either_side() {
    let clean: Vec<String> = (0..20).map(|_| "10".to_string()).collect();
    let mut dirty = clean.clone();
    dirty[3] = "ten".into();
    let clean: Vec<&str> = clean.iter().map(String::as_str).collect();
    let dirty: Vec<&str> = dirty.iter().map(String::as_str).collect();
    let (clean, dirty) = (csv(&clean), csv(&dirty));
    for (report, baseline, named) in [
        (&dirty, &clean, "this report"),
        (&clean, &dirty, "the baseline"),
    ] {
        for scope in [PolicyScope::FullSource, PolicyScope::Observed] {
            let result = against(&limit(10.0).scope(scope), report, baseline);
            assert_eq!(status(&result), "not_assessed");
            let message = &result.checks[0].message;
            assert!(message.starts_with("1 non-null value"), "{message}");
            assert!(message.contains(named), "{message}");
        }
    }
}

#[test]
fn a_partial_read_is_unevaluated_under_full_source_only() {
    let source = file(".csv", &format!("v\n{}", "5\n".repeat(200)));
    let whole = Profiler::new().analyze_file(source.path()).unwrap();
    let part = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(source.path())
        .unwrap();
    for (report, baseline) in [(&part, &whole), (&whole, &part)] {
        let result = against(&limit(10.0), report, baseline);
        assert!(
            matches!(
                result.checks[0].not_evaluated(),
                Some(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::Truncated,
                    ..
                })
            ),
            "{:#?}",
            result.checks
        );
        let observed = against(&limit(10.0).scope(PolicyScope::Observed), report, baseline);
        assert_eq!(status(&observed), "passed");
    }
}

#[test]
fn a_column_that_cannot_be_compared_says_why() {
    let numbers = csv(&["1", "2"]);
    let text = csv(&["a", "b"]);
    let result = against(&limit(10.0), &text, &numbers);
    assert_eq!(status(&result), "not_assessed");
    assert_eq!(
        result.checks[0].message,
        "this column is typed as string, so it has no mean"
    );

    let missing = QualityPolicy::new().max_mean_change("gone", 10.0);
    assert_eq!(
        status(&against(&missing, &numbers, &numbers)),
        "column_not_profiled"
    );
    let other = Profiler::new()
        .analyze_file(file(".csv", "w\n1\n2\n").path())
        .unwrap();
    assert_eq!(
        status(&against(&limit(10.0), &numbers, &other)),
        "not_in_baseline"
    );

    // Written before the report said which text counts as null.
    let mut document: Value = serde_json::to_value(&numbers).unwrap();
    document["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("null_tokens")
        .expect("reports record null_tokens");
    let old: ProfileReport = serde_json::from_value(document).unwrap();
    assert_eq!(
        status(&against(&limit(10.0), &numbers, &old)),
        "definition_not_comparable"
    );
}

/// The same bytes gave another mean before `json_number_reading`, so an older
/// baseline is held only where the source may hold a JSON number.
#[test]
fn an_older_reading_of_json_numbers_is_not_compared() {
    let values = ["1000000000000000.01", "-1000000000000000", "1"];
    for (report, expected) in [
        (csv(&values), "passed"),
        (jsonl(&values), "definition_not_comparable"),
    ] {
        let mut document: Value = serde_json::to_value(&report).unwrap();
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        for form in [&mut document, &mut summary] {
            form["metric_semantics"]
                .as_object_mut()
                .unwrap()
                .remove("json_number_reading")
                .expect("reports record json_number_reading");
        }
        let document: ProfileReport = serde_json::from_value(document).unwrap();
        for side in [
            ReportSide::from_report(&document),
            ReportSide::from_summary_json(&summary.to_string()).unwrap(),
        ] {
            let result = limit(0.0).evaluate_against(&report, &side).unwrap();
            assert_eq!(status(&result), expected);
        }
    }
}

#[test]
fn the_rule_needs_a_baseline_and_a_percentage() {
    assert_eq!(
        limit(10.0).evaluate(&csv(&["1"])).unwrap_err(),
        PolicyError::BaselineRequired
    );
    for bad in [-1.0, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            limit(bad).validate(),
            Err(PolicyError::ThresholdOutOfRange {
                code: CheckCode::MaxMeanChange,
                ..
            })
        ));
    }
    let message = limit(-1.0).validate().unwrap_err().to_string();
    assert!(message.contains("at least 0"), "{message}");
    assert!(!message.contains("100"), "{message}");
    assert!(limit(250.0).validate().is_ok());
}
