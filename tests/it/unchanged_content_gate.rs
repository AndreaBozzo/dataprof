//! Baseline rule for content that stopped changing, `max_unchanged_days`
//! (#1546).
//!
//! No fixture has a date column: that is the case the date rules cannot read.
//! `python/tests/test_unchanged_content_gate.py` is the Python twin and covers
//! the input routes.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, EvidenceGap, GateResult, MetricValue, NaiveDate, NotEvaluated,
    PolicyError, PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide, StopCondition,
    Verdict,
};
use serde_json::{Value, json};

const LIST: &str = "code,label\nA,alpha\nB,beta\nC,gamma\n";

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn profile_with(
    body: &str,
    suffix: &str,
    on: &str,
    configure: impl FnOnce(Profiler) -> Profiler,
) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(body.as_bytes()).unwrap();
    file.flush().unwrap();
    configure(Profiler::new().reference_date(day(on)))
        .analyze_file(file.path())
        .unwrap()
}

fn profile(body: &str, on: &str) -> ProfileReport {
    profile_with(body, ".csv", on, |profiler| profiler)
}

/// A report with no digest, as every route but a local file or buffer records.
pub(super) fn undigested(body: &str, on: &str) -> ProfileReport {
    profile_with(body, ".csv", on, |profiler| profiler.content_digest(false))
}

fn saved(report: &ProfileReport) -> ProfileReport {
    serde_json::from_str(&report.to_json().unwrap()).unwrap()
}

pub(super) fn without(report: &ProfileReport, pointer: &str, key: &str) -> ProfileReport {
    let mut document = serde_json::to_value(report).unwrap();
    let removed = document
        .pointer_mut(pointer)
        .and_then(Value::as_object_mut)
        .and_then(|object| object.remove(key));
    assert!(removed.is_some(), "{pointer} has no {key}");
    serde_json::from_value(document).unwrap()
}

pub(super) fn evaluate(current: &ProfileReport, baseline: &ProfileReport, days: u32) -> GateResult {
    QualityPolicy::new()
        .max_unchanged_days(days)
        .evaluate_against(current, &ReportSide::from_report(baseline))
        .unwrap()
}

fn only_check(result: &GateResult) -> &Check {
    let [check] = result.checks.as_slice() else {
        panic!("one check expected, got {:?}", result.checks);
    };
    assert_eq!(check.code, CheckCode::MaxUnchangedDays);
    assert_eq!(check.column, None);
    check
}

fn first_and_last(report: &ProfileReport) -> (String, String) {
    let seen = report.content_seen.expect("content_seen recorded");
    (seen.first.to_string(), seen.last.to_string())
}

#[test]
fn a_frozen_source_fails_across_promoted_runs_and_recovers() {
    let mut baseline = saved(&profile(LIST, "2026-06-10"));
    assert_eq!(
        first_and_last(&baseline),
        ("2026-06-10".into(), "2026-06-10".into())
    );
    for (on, days) in [("2026-06-11", 1), ("2026-06-12", 2), ("2026-06-13", 3)] {
        let run = profile(LIST, on);
        let result = evaluate(&run, &baseline, 3);
        assert_eq!(result.verdict, Verdict::Pass, "{on}");
        assert_eq!(only_check(&result).observed, Some(MetricValue::Days(days)));
        baseline = saved(&run.for_promotion(&ReportSide::from_report(&baseline)));
        assert_eq!(first_and_last(&baseline), ("2026-06-10".into(), on.into()));
    }

    let result = evaluate(&profile(LIST, "2026-06-14"), &baseline, 3);
    assert_eq!(result.verdict, Verdict::Fail);
    let check = only_check(&result);
    assert_eq!(check.observed, Some(MetricValue::Days(4)));
    let reading = check.baseline.unwrap();
    assert_eq!(reading.observed, Some(MetricValue::Date(day("2026-06-10"))));
    assert_eq!(reading.change, None);

    let refreshed = profile(&format!("{LIST}D,delta\n"), "2026-06-14");
    let result = evaluate(&refreshed, &baseline, 3);
    assert_eq!(result.verdict, Verdict::Pass);
    assert_eq!(only_check(&result).observed, Some(MetricValue::Days(0)));
    let promoted = refreshed.for_promotion(&ReportSide::from_report(&baseline));
    assert_eq!(
        first_and_last(&promoted),
        ("2026-06-14".into(), "2026-06-14".into())
    );
}

/// Every content the rule compares, with the answer: `true` for the same.
#[test]
fn what_counts_as_the_same_content() {
    let cases: [(&str, &str, bool); 8] = [
        ("same rows", LIST, true),
        (
            "rows in another order",
            "code,label\nC,gamma\nA,alpha\nB,beta\n",
            true,
        ),
        (
            "other bytes for the same values",
            "code,label\r\n\"A\",alpha\r\nB,beta\r\nC,gamma\r\n",
            true,
        ),
        ("one value", "code,label\nA,alpha\nB,beta\nC,GAMMA\n", false),
        (
            "one value to null",
            "code,label\nA,alpha\nB,beta\nC,\n",
            false,
        ),
        ("one row fewer", "code,label\nA,alpha\nB,beta\n", false),
        (
            "a column added",
            "code,label,n\nA,alpha,1\nB,beta,1\nC,gamma,1\n",
            false,
        ),
        ("a column removed", "code\nA\nB\nC\n", false),
    ];
    let mut wrong = Vec::new();
    for digest in [true, false] {
        let read = |body: &str, on: &str| {
            profile_with(body, ".csv", on, |profiler| profiler.content_digest(digest))
        };
        let baseline = read(LIST, "2026-06-01");
        for (name, body, same) in &cases {
            let run = read(body, "2026-06-30");
            let check = only_check(&evaluate(&run, &baseline, 10)).clone();
            let carried = run
                .for_promotion(&ReportSide::from_report(&baseline))
                .content_seen
                .unwrap()
                .first
                == day("2026-06-01");
            let status = if *same {
                CheckStatus::Failed
            } else {
                CheckStatus::Passed
            };
            if check.status != status || carried != *same {
                wrong.push(format!("{name}, digest={digest}: {check:?} {carried}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_comparison_that_settles_nothing_is_never_a_pass() {
    let read = undigested;
    let capped = |on: &str| {
        profile_with(LIST, ".csv", on, |profiler| {
            profiler
                .content_digest(false)
                .stop_when(StopCondition::MaxRows(2))
        })
    };
    let projected = |on: &str| {
        profile_with(LIST, ".csv", on, |profiler| {
            profiler
                .content_digest(false)
                .columns(vec!["code".to_string()])
        })
    };
    let nested = |on: &str| {
        profile_with("{\"id\":1,\"tags\":[1,2]}\n", ".jsonl", on, |profiler| {
            profiler.content_digest(false)
        })
    };
    let cases = [
        (
            "partial run",
            capped("2026-06-02"),
            read(LIST, "2026-06-01"),
        ),
        (
            "partial baseline",
            read(LIST, "2026-06-02"),
            capped("2026-06-01"),
        ),
        (
            "projected run",
            projected("2026-06-02"),
            read(LIST, "2026-06-01"),
        ),
        (
            "projected baseline",
            read(LIST, "2026-06-02"),
            projected("2026-06-01"),
        ),
        ("nested column", nested("2026-06-02"), nested("2026-06-01")),
    ];
    let mut wrong = Vec::new();
    for (name, run, baseline) in &cases {
        for scope in [PolicyScope::FullSource, PolicyScope::Observed] {
            // One day is within the allowance, so a guess would pass.
            let result = QualityPolicy::new()
                .scope(scope)
                .max_unchanged_days(10)
                .evaluate_against(run, &ReportSide::from_report(baseline))
                .unwrap();
            let check = only_check(&result);
            let expected = match (*name, check.not_evaluated()) {
                ("partial run" | "partial baseline", Some(reason)) => {
                    matches!(reason, NotEvaluated::EvidenceIncomplete { gap, .. }
                        if *gap == EvidenceGap::Truncated)
                }
                ("projected run" | "projected baseline", Some(reason)) => {
                    *reason == NotEvaluated::ColumnNotProfiled
                }
                ("nested column", Some(reason)) => {
                    matches!(reason, NotEvaluated::FingerprintUnavailable { .. })
                        && check.message.contains("`tags`")
                }
                _ => false,
            };
            if !expected || result.verdict != Verdict::Inconclusive || check.observed.is_some() {
                wrong.push(format!("{name}, {scope:?}: {check:?}"));
            }
        }
        // Content that cannot be shown to be the same starts a new count.
        let promoted = run.for_promotion(&ReportSide::from_report(baseline));
        if promoted.content_seen != run.content_seen {
            wrong.push(format!("{name}: carried {:?}", promoted.content_seen));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn equal_digests_settle_what_the_fingerprints_cannot() {
    let body = "{\"id\":1,\"tags\":[1,2]}\n";
    let read = |on: &str| profile_with(body, ".jsonl", on, |profiler| profiler);
    let result = evaluate(&read("2026-06-20"), &read("2026-06-01"), 10);
    assert_eq!(result.verdict, Verdict::Fail);
    assert_eq!(
        only_check(&result).observed,
        Some(MetricValue::Days(19)),
        "{result:?}"
    );
}

#[test]
fn a_different_row_count_settles_a_source_without_fingerprints() {
    let read = |body: &str, on: &str| {
        profile_with(body, ".jsonl", on, |profiler| {
            profiler.content_digest(false)
        })
    };
    let baseline = read("{\"tags\":[1]}\n", "2026-06-01");
    let run = read("{\"tags\":[1]}\n{\"tags\":[1]}\n", "2026-06-20");
    let result = evaluate(&run, &baseline, 10);
    assert_eq!(result.verdict, Verdict::Pass, "{result:?}");
}

#[test]
fn an_older_baseline_is_not_in_baseline_until_the_content_changes() {
    let baseline = without(&profile(LIST, "2026-06-01"), "", "content_seen");
    let check = only_check(&evaluate(&profile(LIST, "2026-06-30"), &baseline, 10)).clone();
    assert_eq!(check.not_evaluated(), Some(&NotEvaluated::NotInBaseline));
    assert_eq!(check.observed, None);

    let changed = evaluate(
        &undigested("code,label\nZ,z\n", "2026-06-30"),
        &baseline,
        10,
    );
    assert_eq!(changed.verdict, Verdict::Pass);

    // A stored report as the current side may predate the field too.
    let old = without(&profile(LIST, "2026-06-30"), "", "content_seen");
    let result = evaluate(&old, &profile(LIST, "2026-06-01"), 10);
    assert!(matches!(
        only_check(&result).not_evaluated(),
        Some(NotEvaluated::SettingUnrecorded { setting, .. }) if setting == "content_seen"
    ));
}

#[test]
fn the_day_is_the_reference_date_also_without_a_quality_score() {
    use dataprof::MetricPack;
    let report = profile_with(LIST, ".csv", "2020-02-29", |profiler| {
        profiler.metric_packs(vec![MetricPack::Schema])
    });
    assert!(report.quality.is_none());
    assert_eq!(
        first_and_last(&report),
        ("2020-02-29".into(), "2020-02-29".into())
    );
}

#[test]
fn an_earlier_reference_date_never_counts_negative_days() {
    let baseline = profile(LIST, "2026-06-30");
    let run = profile(LIST, "2026-06-01");
    let result = evaluate(&run, &baseline, 0);
    assert_eq!(only_check(&result).observed, Some(MetricValue::Days(0)));
    let promoted = run.for_promotion(&ReportSide::from_report(&baseline));
    assert_eq!(
        first_and_last(&promoted),
        ("2026-06-01".into(), "2026-06-01".into())
    );
}

#[test]
fn the_rule_needs_a_baseline_and_a_first_run_records_it() {
    let policy = QualityPolicy::new().max_unchanged_days(1);
    let report = profile(LIST, "2026-06-01");
    assert!(matches!(
        policy.evaluate(&report),
        Err(PolicyError::BaselineRequired)
    ));
    let first = policy.evaluate_first_run(&report).unwrap();
    assert_eq!(only_check(&first).status, CheckStatus::NotApplicable);
}

#[test]
fn content_seen_is_additive_and_malformed_values_are_refused() {
    let report = profile(LIST, "2026-06-01");
    let mut document = serde_json::to_value(&report).unwrap();
    assert_eq!(
        document["content_seen"],
        json!({"first": "2026-06-01", "last": "2026-06-01"})
    );
    for malformed in [
        json!(null),
        json!("2026-06-01"),
        json!({"first": "2026-06-01"}),
        json!({"first": "06/01/2026", "last": "2026-06-01"}),
    ] {
        document["content_seen"] = malformed.clone();
        assert!(
            serde_json::from_value::<ProfileReport>(document.clone()).is_err(),
            "{malformed}"
        );
    }
}
