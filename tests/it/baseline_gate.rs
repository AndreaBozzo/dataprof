//! Baseline-relative quality-gate rules (#749).
//!
//! `python/tests/test_baseline_gate.py` is the Python twin.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, DiagnosticCode, EvidenceGap, GateResult, NotEvaluated,
    PolicyError, PolicyScope, ProfileReport, Profiler, QualityDimension, QualityPolicy, ReportSide,
    StopCondition, Verdict,
};
use serde_json::{Value, json};

fn csv(contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file
}

fn profile(contents: &str) -> ProfileReport {
    let file = csv(contents);
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn profile_json(contents: &str) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn against(policy: &QualityPolicy, report: &ProfileReport, baseline: &ProfileReport) -> GateResult {
    policy
        .evaluate_against(report, &ReportSide::from_report(baseline))
        .unwrap()
}

fn check<'a>(result: &'a GateResult, code: CheckCode, subject: Option<&str>) -> &'a Check {
    result
        .checks
        .iter()
        .find(|check| {
            check.code == code
                && subject.is_none_or(|name| {
                    check.column.as_deref() == Some(name)
                        || check.dimension.map(|d| d.to_string()).as_deref() == Some(name)
                })
        })
        .unwrap_or_else(|| panic!("no {code} check for {subject:?}"))
}

fn names(values: &[&str]) -> Vec<String> {
    values.iter().map(|name| (*name).to_string()).collect()
}

fn reason(check: &Check) -> Option<&NotEvaluated> {
    check.not_evaluated()
}

const CLEAN: &str = "id,amount\n1,10\n2,20\n3,30\n4,40\n";
/// A text column beside spaced ISO datetimes with an offset, and a column of
/// them alone, which 0.14 reads as dates and 0.13 as text (#1340).
const SPACED_DATETIMES: &str = "id,event,logged_at\n\
    1,heartbeat,2026-06-01 12:00:00+00:00\n\
    2,2026-06-01 12:05:00+00:00,2026-06-01 12:05:00.250Z\n\
    3,restart,2026-06-02 08:30:00+02:00\n";
const WITH_NULLS: &str = "id,amount\n1,10\n2,\n3,\n4,40\n";

fn drift_policy() -> QualityPolicy {
    QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .max_null_percentage_increase_any(0.0)
}

#[test]
fn unchanged_data_passes_every_change_rule() {
    let baseline = profile(CLEAN);
    let report = profile(CLEAN);
    let result = against(&drift_policy(), &report, &baseline);

    assert_eq!(result.verdict, Verdict::Pass, "{:#?}", result.checks);
    let codes: Vec<_> = result
        .checks
        .iter()
        .map(|check| (check.code, check.column.clone()))
        .collect();
    assert_eq!(
        codes,
        [
            (CheckCode::MaxQualityScoreDrop, None),
            (CheckCode::MaxDimensionScoreDrop, None),
            (CheckCode::MaxNullPercentageIncrease, Some("id".to_string())),
            (
                CheckCode::MaxNullPercentageIncrease,
                Some("amount".to_string())
            ),
        ]
    );
    let comparison = result.baseline.as_ref().unwrap();
    assert_eq!(
        comparison.reports.a.id.as_deref(),
        Some(baseline.id.as_str())
    );
    assert_eq!(comparison.reports.b.id.as_deref(), Some(report.id.as_str()));
}

#[test]
fn a_degradation_fails_and_an_improvement_passes() {
    let clean = profile(CLEAN);
    let nulls = profile(WITH_NULLS);
    let policy = QualityPolicy::new()
        .max_dimension_score_drop(QualityDimension::Completeness, 5.0)
        .max_null_percentage_increase("amount", 10.0);

    let worse = against(&policy, &nulls, &clean);
    assert_eq!(worse.verdict, Verdict::Fail);
    let completeness = check(
        &worse,
        CheckCode::MaxDimensionScoreDrop,
        Some("completeness"),
    );
    assert!(completeness.is_violation());
    let amount = check(&worse, CheckCode::MaxNullPercentageIncrease, Some("amount"));
    assert!(amount.is_violation());
    let document = serde_json::to_value(amount).unwrap();
    assert_eq!(document["observed"], json!(50.0));
    assert_eq!(
        document["baseline"],
        json!({"observed": 0.0, "evidence": {"coverage": "complete"}, "change": 50.0})
    );
    assert_eq!(
        document["expected"],
        json!({"comparison": "change_at_most", "value": 10.0})
    );

    let better = against(&policy, &clean, &nulls);
    assert_eq!(better.verdict, Verdict::Pass, "{:#?}", better.checks);
}

#[test]
fn a_change_rule_needs_a_baseline_and_a_percentage() {
    let report = profile(CLEAN);
    assert_eq!(
        drift_policy().evaluate(&report).unwrap_err(),
        PolicyError::BaselineRequired
    );
    let error = QualityPolicy::new()
        .max_null_percentage_increase("amount", 101.0)
        .evaluate_against(&report, &ReportSide::from_report(&report))
        .unwrap_err();
    assert!(
        matches!(
            &error,
            PolicyError::ThresholdOutOfRange { code: CheckCode::MaxNullPercentageIncrease, subject: Some(column), .. }
                if column == "amount"
        ),
        "{error:?}"
    );
    // A baseline alone is not a requirement.
    assert_eq!(
        QualityPolicy::new()
            .evaluate_against(&report, &ReportSide::from_report(&report))
            .unwrap_err(),
        PolicyError::NoRequirements
    );
}

#[test]
fn absolute_and_change_rules_evaluate_together_absolute_first() {
    let baseline = profile(CLEAN);
    let report = profile(WITH_NULLS);
    let result = against(
        &QualityPolicy::new()
            .min_rows(1)
            .max_null_percentage("amount", 100.0)
            .max_null_percentage_increase("amount", 0.0),
        &report,
        &baseline,
    );
    let codes: Vec<_> = result.checks.iter().map(|check| check.code).collect();
    assert_eq!(
        codes,
        [
            CheckCode::MinRows,
            CheckCode::MaxNullPercentage,
            CheckCode::MaxNullPercentageIncrease
        ]
    );
    assert_eq!(
        result
            .checks
            .iter()
            .map(|check| check.baseline.is_some())
            .collect::<Vec<_>>(),
        [false, false, true]
    );
    assert_eq!(result.verdict, Verdict::Fail);
}

#[test]
fn a_changed_column_set_leaves_dataset_rules_unevaluated_and_column_rules_decisive() {
    let baseline = profile(CLEAN);
    let added = profile("id,amount,note\n1,10,\n2,20,\n3,30,\n4,40,x\n");
    let result = against(
        &drift_policy().max_null_percentage_increase("note", 0.0),
        &added,
        &baseline,
    );

    for code in [
        CheckCode::MaxQualityScoreDrop,
        CheckCode::MaxDimensionScoreDrop,
    ] {
        assert_eq!(
            reason(check(&result, code, None)),
            Some(&NotEvaluated::SchemaChanged),
            "{code}"
        );
    }
    // The new column has no baseline: only the rule that names it reads it,
    // and it cannot be decided.
    let note = check(&result, CheckCode::MaxNullPercentageIncrease, Some("note"));
    assert_eq!(reason(note), Some(&NotEvaluated::NotInBaseline));
    let wildcard: Vec<_> = result
        .checks
        .iter()
        .filter(|check| check.code == CheckCode::MaxNullPercentageIncrease)
        .filter_map(|check| check.column.as_deref())
        .collect();
    assert_eq!(wildcard, ["note", "id", "amount"]);
    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        result.baseline.as_ref().unwrap().schema.added,
        ["note".to_string()]
    );

    // A shared column's rule still decides the verdict: a failure beats the
    // unevaluated dataset-level rules.
    let worse = profile("id,amount,note\n1,10,\n2,,\n3,,\n4,40,x\n");
    let result = against(&drift_policy(), &worse, &baseline);
    assert_eq!(result.verdict, Verdict::Fail);
    // `*` covers the shared columns only; the unnamed new one gets no rule.
    let covered: Vec<_> = result
        .checks
        .iter()
        .filter_map(|check| check.column.as_deref())
        .collect();
    assert_eq!(covered, ["id", "amount"]);
    assert!(
        check(
            &result,
            CheckCode::MaxNullPercentageIncrease,
            Some("amount")
        )
        .is_violation()
    );

    // A removed column has no profile in the evaluated report.
    let removed = profile("id\n1\n2\n3\n4\n");
    let result = against(
        &QualityPolicy::new().max_null_percentage_increase("amount", 0.0),
        &removed,
        &baseline,
    );
    assert_eq!(
        reason(check(
            &result,
            CheckCode::MaxNullPercentageIncrease,
            Some("amount")
        )),
        Some(&NotEvaluated::ColumnNotProfiled)
    );
}

#[test]
fn a_score_either_side_lacks_is_unevaluated() {
    let undated = profile("d\nabc\nxyz\n");
    let dated = profile("d\n2026-01-01\n2026-01-02\n");
    let policy = QualityPolicy::new().max_dimension_score_drop(QualityDimension::Timeliness, 0.0);

    let new_dimension = against(&policy, &dated, &undated);
    assert_eq!(
        reason(check(
            &new_dimension,
            CheckCode::MaxDimensionScoreDrop,
            None
        )),
        Some(&NotEvaluated::NotInBaseline)
    );
    let neither = against(&policy, &undated, &undated);
    assert_eq!(
        reason(check(&neither, CheckCode::MaxDimensionScoreDrop, None)),
        Some(&NotEvaluated::NotAssessed)
    );

    let mut document = serde_json::to_value(&dated).unwrap();
    document["quality"] = Value::Null;
    document["quality_status"] = json!({"state": "not_requested"});
    let unassessed: ProfileReport = serde_json::from_value(document).unwrap();
    let result = against(&policy, &unassessed, &dated);
    assert!(matches!(
        reason(check(&result, CheckCode::MaxDimensionScoreDrop, None)),
        Some(NotEvaluated::QualityUnavailable { quality_status, .. }) if quality_status == "not_requested"
    ));
}

#[test]
fn a_setting_leaves_only_the_scores_it_moves_unevaluated() {
    let file = csv("v\n-3\n-1\n2\n4\n");
    let plain = Profiler::new().analyze_file(file.path()).unwrap();
    let hinted = Profiler::new()
        .positive_columns(vec!["v".to_string()])
        .analyze_file(file.path())
        .unwrap();
    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0);
    let result = against(&policy, &hinted, &plain);

    let changed = |code, subject| match reason(check(&result, code, subject)) {
        Some(NotEvaluated::SettingChanged { setting, .. }) => Some(setting.clone()),
        _ => None,
    };
    assert_eq!(
        changed(CheckCode::MaxQualityScoreDrop, None).as_deref(),
        Some("positive_columns")
    );
    assert_eq!(
        changed(CheckCode::MaxDimensionScoreDrop, Some("accuracy")).as_deref(),
        Some("positive_columns")
    );
    let completeness = check(
        &result,
        CheckCode::MaxDimensionScoreDrop,
        Some("completeness"),
    );
    assert_eq!(completeness.status, CheckStatus::Passed);

    // Timeliness reads the temporal hints.
    let dates = csv("d\n2026-01-01\n2026-01-02\n");
    let undeclared = Profiler::new().analyze_file(dates.path()).unwrap();
    let declared = Profiler::new()
        .temporal_columns(vec!["d".to_string()])
        .analyze_file(dates.path())
        .unwrap();
    let result = against(
        &QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Timeliness, 0.0)
            .max_dimension_score_drop(QualityDimension::Completeness, 0.0),
        &declared,
        &undeclared,
    );
    assert!(matches!(
        reason(check(&result, CheckCode::MaxDimensionScoreDrop, Some("timeliness"))),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "temporal_columns"
    ));
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed
    );

    // No public option sets weights; a document written elsewhere can.
    let mut document = serde_json::to_value(&plain).unwrap();
    document["quality"]["metrics"]["score_weights"] = json!({"completeness": 1.0});
    let reweighted: ProfileReport = serde_json::from_value(document).unwrap();
    let result = against(&policy, &reweighted, &plain);
    assert!(matches!(
        reason(check(&result, CheckCode::MaxQualityScoreDrop, None)),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "score_weights"
    ));
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed
    );
}

#[test]
fn a_baseline_that_predates_a_record_leaves_what_depends_on_it_unevaluated() {
    // Use a ruled numeric column (`age`) so accuracy is scored.
    let report = profile("id,age\n1,10\n2,20\n3,30\n4,40\n");
    let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    // A summary from before 0.10 records no version, and so no hints.
    summary.as_object_mut().unwrap().remove("schema_version");
    let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
    let policy = QualityPolicy::new()
        .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0);
    let result = policy.evaluate_against(&report, &baseline).unwrap();
    assert!(matches!(
        reason(check(&result, CheckCode::MaxDimensionScoreDrop, Some("accuracy"))),
        Some(NotEvaluated::SettingUnrecorded { setting, .. }) if setting == "identifier_columns"
    ));
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed
    );

    // A 0.11 summary records no measurement definitions.
    let legacy = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/legacy_0_11_non_ascii.summary.json"),
    )
    .unwrap();
    let legacy = ReportSide::from_summary_json(&legacy).unwrap();
    let result = QualityPolicy::new()
        .max_null_percentage_increase_any(0.0)
        .max_quality_score_drop(0.0)
        .evaluate_against(&profile("city\nOslo\n"), &legacy)
        .unwrap();
    for check in &result.checks {
        assert!(
            matches!(
                reason(check),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "null_tokens"
            ),
            "{check:#?}"
        );
    }
    assert_eq!(result.verdict, Verdict::Inconclusive);
}

#[test]
fn a_baseline_without_a_score_definition_leaves_the_scores_reading_it_unevaluated() {
    // A baseline that records every other definition, as a 0.12 report does
    // not, so only the one removed separates it from the report (#1005). The
    // overall score and the dimension reading it go unevaluated; the other
    // dimensions are still decided. Each run is one the definition reaches
    // (#1317): a JSON source, a sample.
    let clean = profile("id,age\n1,10\n2,20\n3,30\n4,40\n");
    let json = profile_json(
        r#"[{"id":1,"age":10},{"id":2,"age":20},{"id":3,"age":30},{"id":4,"age":40}]"#,
    );
    let sampled_rows: String = std::iter::once("id,age\n".to_string())
        .chain((0..12_000).map(|row| format!("{row},{}\n", 10 + row % 97)))
        .collect();
    let sampled = profile(&sampled_rows);
    let spaced = profile(SPACED_DATETIMES);
    for (definition, reads, other, report) in [
        ("date_forms", "consistency", "uniqueness", &spaced),
        ("date_forms", "timeliness", "uniqueness", &spaced),
        ("range_rule_count", "accuracy", "uniqueness", &clean),
        ("key_uniqueness_units", "uniqueness", "accuracy", &clean),
        ("key_column_source", "uniqueness", "accuracy", &clean),
        ("accuracy_comparison", "accuracy", "uniqueness", &clean),
        ("json_number_reading", "uniqueness", "completeness", &json),
        ("json_number_reading", "accuracy", "completeness", &json),
        ("json_number_reading", "consistency", "completeness", &json),
        (
            "sampled_score_estimator",
            "accuracy",
            "completeness",
            &sampled,
        ),
    ] {
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove(definition)
            .unwrap_or_else(|| panic!("reports record {definition}"));
        if definition == "sampled_score_estimator" {
            // Simulate a pre-0.15 sampled baseline where accuracy was sampled,
            // written before summaries recorded diagnostic-only sampling.
            summary["quality"]["sampled_dimensions"] = json!(["accuracy"]);
            summary["quality"]
                .as_object_mut()
                .unwrap()
                .remove("diagnostic_sampled_dimensions");
        }
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let dimension = |name: &str| match name {
            "accuracy" => QualityDimension::Accuracy,
            "consistency" => QualityDimension::Consistency,
            "completeness" => QualityDimension::Completeness,
            "uniqueness" => QualityDimension::Uniqueness,
            "timeliness" => QualityDimension::Timeliness,
            other => panic!("no dimension {other}"),
        };
        let result = QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(dimension(reads), 0.0)
            .max_dimension_score_drop(dimension(other), 0.0)
            .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
            .evaluate_against(report, &baseline)
            .unwrap();
        for (code, subject) in [
            (CheckCode::MaxQualityScoreDrop, None),
            (CheckCode::MaxDimensionScoreDrop, Some(reads)),
        ] {
            assert!(
                matches!(
                    reason(check(&result, code, subject)),
                    Some(NotEvaluated::DefinitionNotComparable { definition: missing, .. }) if missing == definition
                ),
                "{definition}: {code:?} {subject:?}"
            );
        }
        for decided in [other, "completeness"] {
            assert_eq!(
                check(&result, CheckCode::MaxDimensionScoreDrop, Some(decided)).status,
                CheckStatus::Passed,
                "{definition}: {decided}"
            );
        }
    }
}

#[test]
fn an_outlier_definition_holds_no_score_open_now_outliers_are_unscored() {
    // Outliers are reported, not scored (`accuracy_scoring: rules_only`), so a
    // baseline without `outlier_units` or `outlier_spread` decides every
    // score, even on a column whose quartiles coincide. A baseline that scored
    // outliers lacks `accuracy_scoring`, which holds those scores open itself.
    let clean = profile(
        "id,age
1,10
2,20
3,30
4,40
",
    );
    let flat = profile(
        "id,age
1,10
2,10
3,10
4,10
",
    );
    for (definition, report) in [("outlier_units", &clean), ("outlier_spread", &flat)] {
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove(definition)
            .unwrap_or_else(|| panic!("reports record {definition}"));
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
            .evaluate_against(report, &baseline)
            .unwrap();
        for check in &result.checks {
            assert_eq!(
                check.status,
                CheckStatus::Passed,
                "{definition}: {check:#?}"
            );
        }
    }
}

#[test]
fn a_definition_no_run_can_reach_does_not_hold_a_score_open() {
    // A CSV read in full, whose numeric columns all have spread: neither
    // side holds a JSON number, scores a sample or tests a column whose
    // quartiles coincide, so a baseline without these definitions decides
    // every score that reads them (#1317).
    let report = profile("id,age\n1,10\n2,20\n3,30\n4,40\n");
    for definition in [
        "json_number_reading",
        "sampled_score_estimator",
        "outlier_spread",
        "date_forms",
        "value_facts",
    ] {
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove(definition)
            .unwrap_or_else(|| panic!("reports record {definition}"));
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityDimension::all()
            .into_iter()
            .fold(
                QualityPolicy::new().max_quality_score_drop(0.0),
                |policy, dimension| policy.max_dimension_score_drop(dimension, 0.0),
            )
            .evaluate_against(&report, &baseline)
            .unwrap();
        let held: Vec<_> = result
            .checks
            .iter()
            .filter(|check| {
                matches!(
                    reason(check),
                    Some(NotEvaluated::DefinitionNotComparable { .. })
                )
            })
            .map(|check| format!("{:?} {:?}", check.dimension, reason(check)))
            .collect();
        assert!(held.is_empty(), "{definition}: {held:?}");
        assert_eq!(
            check(&result, CheckCode::MaxDimensionScoreDrop, Some("accuracy")).status,
            CheckStatus::Passed,
            "{definition}"
        );
    }
}

#[test]
fn partial_evidence_on_either_side_is_unevaluated_under_full_source_only() {
    let rows: String = (0..200).map(|i| format!("{i},{}\n", i * 2)).collect();
    let file = csv(&format!("id,amount\n{rows}"));
    let exact = Profiler::new().analyze_file(file.path()).unwrap();
    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(file.path())
        .unwrap();
    let policy = QualityPolicy::new()
        .max_dimension_score_drop(QualityDimension::Completeness, 100.0)
        .max_null_percentage_increase_any(0.0);

    for (report, baseline) in [(&truncated, &exact), (&exact, &truncated)] {
        let result = against(&policy, report, baseline);
        for check in &result.checks {
            assert!(
                matches!(
                    reason(check),
                    Some(NotEvaluated::EvidenceIncomplete {
                        gap: EvidenceGap::Truncated,
                        ..
                    })
                ),
                "{check:#?}"
            );
        }
        assert_eq!(result.verdict, Verdict::Inconclusive);

        let observed = against(
            &policy.clone().scope(PolicyScope::Observed),
            report,
            baseline,
        );
        assert_eq!(observed.verdict, Verdict::Pass, "{:#?}", observed.checks);
    }
}

#[test]
fn a_0_14_baseline_reaches_date_forms_where_a_minute_datetime_may_be_read() {
    // `minute_datetimes` reads a slash date with hours and minutes as order
    // evidence, which `spaced_iso_datetimes` read as text, and the mixed slash
    // order count reads it in any column (#1451), a numeric one whose values
    // include text too. `single_digit_dates` types `1/2/2024` (8 characters) as
    // a date. Year-month dates lower that threshold to 7 characters
    // (#815).
    let floats = "1.5\n".repeat(11);
    let cases = [
        (
            format!("id,status\n1,ok\n2,fail\n3,{}\n", "x".repeat(6)),
            false,
        ),
        (
            format!("id,status\n1,ok\n2,fail\n3,{}\n", "x".repeat(8)),
            true,
        ),
        (
            "t\n13/2/2026 10:30\n2/13/2026 10:30\nabc\ndef\n".to_string(),
            true,
        ),
        (
            format!("v\n{floats}13/2/2026 10:30\n2/13/2026 10:30\n"),
            true,
        ),
        (format!("v\n{}", "1.5\n".repeat(13)), false),
    ];
    for (contents, held) in cases {
        let report = profile(&contents);
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["date_forms"] = Value::from("spaced_iso_datetimes");
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .evaluate_against(&report, &baseline)
            .unwrap();
        let reason = reason(check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("consistency"),
        ));
        assert_eq!(reason.is_some(), held, "{contents}: {reason:?}");
    }
}

#[test]
fn year_month_date_forms_reach_text_from_seven_characters_and_mixed_typed_columns() {
    let floats = "1.5\n".repeat(11);
    let cases = [
        ("v\nok\n123456\n".to_string(), false),
        ("v\nok\n123456x\n".to_string(), true),
        (format!("v\n{floats}2024-01\n2024-01-02\n"), true),
        (format!("v\n{floats}"), false),
    ];
    let mut wrong = Vec::new();
    for (contents, held) in cases {
        let report = profile(&contents);
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]["date_forms"] = Value::from("month_name_dates");
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .evaluate_against(&report, &baseline)
            .unwrap();
        let actual = reason(check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("consistency"),
        ));
        if actual.is_some() != held {
            wrong.push(format!("{contents:?}: {actual:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn year_month_fingerprints_compare_only_unaffected_columns() {
    let report = profile("Date,id\n2026-08,1\n2026-09,2\n");
    let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    summary["metric_semantics"]["date_forms"] = json!("month_name_dates");
    let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
    let delta = dataprof::ReportDelta::between_sides(&baseline, &ReportSide::from_report(&report));
    for (name, expected) in [("Date", None), ("id", Some(false))] {
        let change = delta.columns.iter().find(|c| c.name == name).unwrap();
        assert_eq!(change.fingerprint_changed, expected, "{name}");
    }
}

#[test]
fn short_text_does_not_reach_date_forms() {
    // A text column whose longest value is shorter than any spaced datetime
    // `date_forms` reads differently holds none, so a baseline without the
    // definition decides consistency. One long value holds it open (#1340).
    let long = format!("id,status\n1,ok\n2,fail\n3,{}\n", "x".repeat(20));
    for (contents, held) in [
        ("id,status\n1,ok\n2,fail\n3,ok\n", false),
        (long.as_str(), true),
    ] {
        let report = profile(contents);
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("date_forms")
            .expect("reports record date_forms");
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .evaluate_against(&report, &baseline)
            .unwrap();
        let reason = reason(check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("consistency"),
        ));
        assert_eq!(reason.is_some(), held, "{contents}: {reason:?}");
    }
}

#[test]
fn a_numeric_column_holding_a_datetime_reaches_date_forms_with_or_without_a_hint() {
    // Timeliness parses a column named by `temporal_columns` whatever its
    // type: a float column holding one spaced datetime with a fraction moves
    // it (#1340 review). Under `minute_datetimes` the column is reached without
    // the hint too, since a value in it that is not a number may be slash
    // order evidence (#815).
    let rows: String = (1..=9).map(|i| format!("{i}.5\n")).collect();
    let file = csv(&format!("reading\n{rows}2026-06-01 12:00:00.5\n"));
    for (hinted, held) in [(false, true), (true, true)] {
        let mut profiler = Profiler::new();
        if hinted {
            profiler = profiler.temporal_columns(vec!["reading".to_string()]);
        }
        let report = profiler.analyze_file(file.path()).unwrap();
        let mut summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("date_forms")
            .expect("reports record date_forms");
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .evaluate_against(&report, &baseline)
            .unwrap();
        let reason = reason(check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("consistency"),
        ));
        assert_eq!(reason.is_some(), held, "hinted {hinted}: {reason:?}");
    }
}

#[test]
fn a_truncated_scan_scored_in_full_does_not_reach_the_sample_definitions() {
    // A scan that stopped after 50 rows, each score over every value it read:
    // under the observed scope, a baseline without `sampled_score_estimator`
    // or `outlier_spread` decides the scores that read them. How much of the
    // source the scan read does not decide whether those definitions move
    // them (#1317).
    let rows: String = (0..200).map(|i| format!("{i},{}\n", 10 + i % 80)).collect();
    let file = csv(&format!("id,age\n{rows}"));
    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(file.path())
        .unwrap();
    for definition in ["sampled_score_estimator", "outlier_spread"] {
        let mut summary: Value = serde_json::from_str(&truncated.summary_json().unwrap()).unwrap();
        summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove(definition)
            .unwrap_or_else(|| panic!("reports record {definition}"));
        let baseline = ReportSide::from_summary_json(&summary.to_string()).unwrap();
        let result = QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .scope(PolicyScope::Observed)
            .evaluate_against(&truncated, &baseline)
            .unwrap();
        for check in &result.checks {
            assert_eq!(
                check.status,
                CheckStatus::Passed,
                "{definition}: {check:#?}"
            );
        }
    }
}

#[test]
fn a_saved_baseline_gives_the_verdict_the_live_one_does() {
    let baseline = profile(WITH_NULLS);
    let report = profile(CLEAN);
    let policy = drift_policy().max_dimension_score_drop(QualityDimension::Uniqueness, 0.0);
    let live = serde_json::to_value(against(&policy, &report, &baseline)).unwrap();

    let reloaded: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&baseline).unwrap()).unwrap();
    let canonical = serde_json::to_value(against(&policy, &report, &reloaded)).unwrap();
    assert_eq!(canonical, live);

    let flat = ReportSide::from_summary_json(&baseline.summary_json().unwrap()).unwrap();
    let mut summary =
        serde_json::to_value(policy.evaluate_against(&report, &flat).unwrap()).unwrap();
    // A flat summary records neither identity field.
    assert_eq!(summary["baseline"]["reports"]["a"]["id"], Value::Null);
    summary["baseline"]["reports"]["a"]["id"] = json!(baseline.id);
    summary["baseline"]["reports"]["a"]["timestamp"] = json!(baseline.timestamp);
    assert_eq!(summary, live);
}

#[test]
fn the_document_keeps_the_absolute_shape_and_adds_the_baseline() {
    let report = profile(CLEAN);
    let absolute =
        serde_json::to_value(QualityPolicy::new().min_rows(1).evaluate(&report).unwrap()).unwrap();
    assert!(absolute.get("baseline").is_none());
    assert!(absolute["checks"][0].get("baseline").is_none());

    let relative = serde_json::to_value(against(&drift_policy(), &report, &report)).unwrap();
    let keys: Vec<_> = relative.as_object().unwrap().keys().cloned().collect();
    assert_eq!(
        keys,
        [
            "schema_version",
            "verdict",
            "scope",
            "evidence",
            "checks",
            "baseline",
            "generator",
            "source_identity"
        ]
    );
    assert_eq!(
        relative["baseline"]["schema"],
        json!({"added": [], "removed": [], "common": ["id", "amount"]})
    );
    // A permitted drop of zero is 0.0, not -0.0.
    assert_eq!(
        serde_json::to_string(&relative["checks"][0]["expected"]).unwrap(),
        r#"{"comparison":"change_at_least","value":0.0}"#
    );
    // The completeness rule, which is decided.
    let keys: Vec<_> = relative["checks"][1]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(
        keys,
        [
            "code",
            "dimension",
            "expected",
            "observed",
            "scope",
            "evidence",
            "baseline",
            "status",
            "message"
        ]
    );
}

#[test]
fn the_overall_score_needs_the_same_assessed_dimensions() {
    // Same column, but only the dated side has anything for timeliness.
    let undated = profile("d\nabc\nxyz\n");
    let dated = profile("d\n2026-01-01\n2026-01-02\n");
    let result = against(
        &QualityPolicy::new().max_quality_score_drop(100.0),
        &dated,
        &undated,
    );
    assert_eq!(
        reason(&result.checks[0]),
        Some(&NotEvaluated::DimensionsChanged)
    );
}

#[test]
fn order_and_pairing_the_reports_cannot_show_are_not_assumed_the_same() {
    let keys = csv("a,b\n1,1\n2,1\n3,2\n");
    let ordered = |columns: &[&str]| {
        Profiler::new()
            .identifier_columns(names(columns))
            .analyze_file(keys.path())
            .unwrap()
    };
    let policy = QualityPolicy::new().max_dimension_score_drop(QualityDimension::Uniqueness, 100.0);
    // The first identifier present is the uniqueness key, so order matters.
    let reordered = against(&policy, &ordered(&["b", "a"]), &ordered(&["a", "b"]));
    assert!(matches!(
        reason(&reordered.checks[0]),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "identifier_columns"
    ));
    let same = against(&policy, &ordered(&["a", "b"]), &ordered(&["a", "b"]));
    assert_eq!(same.checks[0].status, CheckStatus::Passed);

    // A report records the pairing itself from 0.14 (#1029);
    // `temporal_pairs_record.rs` covers pairs that differ and a baseline
    // written before, which recorded only the columns the pairs named.
    let dates = csv("start,end\n2026-01-01,2026-01-02\n2026-01-03,2026-01-04\n");
    let paired = Profiler::new()
        .temporal_pairs(vec![("start".to_string(), "end".to_string())])
        .analyze_file(dates.path())
        .unwrap();
    let policy = QualityPolicy::new().max_dimension_score_drop(QualityDimension::Timeliness, 100.0);
    assert_eq!(
        against(&policy, &paired, &paired).checks[0].status,
        CheckStatus::Passed
    );
    let unpaired = Profiler::new().analyze_file(dates.path()).unwrap();
    assert_eq!(
        against(&policy, &unpaired, &unpaired).checks[0].status,
        CheckStatus::Passed
    );

    // Validity reads the pattern locale, which both reports record (#1010);
    // `pattern_locale_record.rs` covers a locale that differs.
    let policy = QualityPolicy::new().max_dimension_score_drop(QualityDimension::Validity, 100.0);
    let emails = profile("email\na@example.com\nb@example.com\n");
    assert_eq!(
        against(&policy, &emails, &emails).checks[0].status,
        CheckStatus::Passed
    );
}

#[test]
fn an_allowance_is_compared_at_the_serialized_precision() {
    // One null in 10,000 values moves the null percentage and completeness
    // by exactly 0.01 points.
    let rows: String = (1..10_000).map(|i| format!("{i}\n")).collect();
    let baseline = profile(&format!("v\n0\n{rows}"));
    let with_null = profile(&format!("v\nNA\n{rows}"));
    let decide = |points: f64| {
        let result = against(
            &QualityPolicy::new()
                .max_dimension_score_drop(QualityDimension::Completeness, points)
                .max_null_percentage_increase("v", points),
            &with_null,
            &baseline,
        );
        serde_json::to_value(&result.checks).unwrap()
    };
    // 0.006 serializes as 0.01, the change it is compared with.
    let checks = decide(0.006);
    for check in checks.as_array().unwrap() {
        assert_eq!(check["status"], json!("passed"), "{check:#}");
        assert_eq!(check["baseline"]["change"].as_f64().unwrap().abs(), 0.01);
        assert_eq!(check["expected"]["value"].as_f64().unwrap().abs(), 0.01);
    }
    for check in decide(0.004).as_array().unwrap() {
        assert_eq!(check["status"], json!("failed"), "{check:#}");
        assert_eq!(check["expected"]["value"].as_f64().unwrap().abs(), 0.0);
    }
}

fn diagnostics(result: &GateResult) -> Vec<(DiagnosticCode, &str)> {
    result
        .baseline
        .as_ref()
        .unwrap()
        .diagnostics
        .iter()
        .map(|diagnostic| (diagnostic.code, diagnostic.column.as_str()))
        .collect()
}

const BEFORE: &str = "id,amount,code,gone\n1,10,a,x\n2,20,b,y\n";
const AFTER: &str = "id,amount,code,new\n1,x1,,z\n2,y2,,w\n";

#[test]
fn a_schema_change_is_a_diagnostic_and_moves_no_verdict() {
    let baseline = profile(BEFORE);
    let report = profile(AFTER);
    let policy = QualityPolicy::new().max_null_percentage_increase("id", 0.0);
    let result = against(&policy, &report, &baseline);

    // The one rule passes; four columns changed, one diagnostic each, in
    // the baseline's column order and then the added ones.
    assert_eq!(result.verdict, Verdict::Pass, "{:#?}", result.checks);
    assert_eq!(
        diagnostics(&result),
        [
            (DiagnosticCode::ColumnTypeChanged, "amount"),
            (DiagnosticCode::ColumnAllNull, "code"),
            (DiagnosticCode::ColumnRemoved, "gone"),
            (DiagnosticCode::ColumnAdded, "new"),
        ]
    );
    let messages: Vec<_> = result
        .baseline
        .as_ref()
        .unwrap()
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.message.as_str())
        .collect();
    assert_eq!(
        messages[1..],
        [
            "this column held values in the baseline, and every value read for it in the report \
             is null",
            // Both sides profiled every column, so a missing one was not in
            // the source that side read.
            "the baseline profiled a column the report did not find in its source",
            "the report profiled a column the baseline did not find in its source, so the \
             baseline has nothing to measure its change from",
        ]
    );
    let document = serde_json::to_value(&result).unwrap();
    let retyped = &document["baseline"]["diagnostics"][0];
    assert_eq!(
        retyped,
        &json!({
            "code": "column_type_changed",
            "column": "amount",
            "data_type": {"a": "integer", "b": "string"},
            "message": "this column holds values on both sides, and its inferred type differs",
        })
    );
    let keys: Vec<_> = document["baseline"]["diagnostics"][1]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(keys, ["code", "column", "message"]);

    // Nothing changed: analyzed, and empty rather than absent.
    let same = serde_json::to_value(against(&policy, &baseline, &baseline)).unwrap();
    assert_eq!(same["baseline"]["diagnostics"], json!([]));
    // No baseline, no comparison: absent.
    let absolute =
        serde_json::to_value(QualityPolicy::new().min_rows(1).evaluate(&report).unwrap()).unwrap();
    assert!(absolute.get("baseline").is_none());
}

#[test]
fn an_all_null_side_establishes_no_type_and_a_rounded_100_is_not_all_null() {
    // The baseline column holds only nulls, so its inferred type says
    // nothing, and a typed column later is not a type change.
    let empty = profile("id,v\n1,\n2,\n");
    let dated = profile("id,v\n1,2026-01-01\n2,2026-01-02\n");
    assert_eq!(diagnostics(&against(&drift_policy(), &dated, &empty)), []);
    // The other way round the column held values and now holds none.
    assert_eq!(
        diagnostics(&against(&drift_policy(), &empty, &dated)),
        [(DiagnosticCode::ColumnAllNull, "v")]
    );

    // One value in 100,000 serializes as 100.00% null, and is still a value.
    // A blank line is no row, so the nulls sit beside an id.
    let nulls: String = (1..100_000).map(|i| format!("{i},\n")).collect();
    let nearly = profile(&format!("id,v\n0,7\n{nulls}"));
    let full = profile("id,v\n1,1\n2,2\n");
    let result = against(&drift_policy(), &nearly, &full);
    let column = &serde_json::to_value(&result.checks).unwrap()[3];
    assert_eq!(column["observed"], json!(100.0), "{column:#}");
    assert_eq!(diagnostics(&result), []);
}

#[test]
fn a_flat_summary_baseline_gives_the_same_diagnostics_and_omits_what_it_lacks() {
    let baseline = profile(BEFORE);
    let report = profile(AFTER);
    let policy = QualityPolicy::new().max_null_percentage_increase("id", 0.0);
    let live = against(&policy, &report, &baseline);

    let summary = baseline.summary_json().unwrap();
    let flat = policy
        .evaluate_against(&report, &ReportSide::from_summary_json(&summary).unwrap())
        .unwrap();
    assert_eq!(
        flat.baseline.as_ref().unwrap().diagnostics,
        live.baseline.as_ref().unwrap().diagnostics
    );

    let edited = |edit: &dyn Fn(&mut serde_json::Map<String, Value>)| {
        let mut document: Value = serde_json::from_str(&summary).unwrap();
        for column in document["columns"].as_array_mut().unwrap() {
            edit(column.as_object_mut().unwrap());
        }
        let side = ReportSide::from_summary_json(&document.to_string()).unwrap();
        policy.evaluate_against(&report, &side).unwrap()
    };
    // A type this build does not know comes from a later release, and reads
    // as unrecorded rather than as a change or a decode error.
    let future = edited(&|column| {
        column.insert("data_type".to_string(), json!("future_type"));
    });
    assert_eq!(
        diagnostics(&future),
        [
            (DiagnosticCode::ColumnAllNull, "code"),
            (DiagnosticCode::ColumnRemoved, "gone"),
            (DiagnosticCode::ColumnAdded, "new"),
        ]
    );
    // Without the counts, neither the type nor the nulls can be read.
    let uncounted = edited(&|column| {
        column.remove("total_count");
        column.remove("null_count");
    });
    assert_eq!(
        diagnostics(&uncounted),
        [
            (DiagnosticCode::ColumnRemoved, "gone"),
            (DiagnosticCode::ColumnAdded, "new"),
        ]
    );
}

#[test]
fn a_type_change_the_identifier_hint_explains_names_the_hint() {
    let keys = csv("id,n\n1,5\n2,6\n");
    let hinted = Profiler::new()
        .identifier_columns(names(&["id"]))
        .analyze_file(keys.path())
        .unwrap();
    let plain = Profiler::new().analyze_file(keys.path()).unwrap();
    let policy = QualityPolicy::new().max_null_percentage_increase("n", 0.0);

    // Same data: only the hint retyped `id`, and the diagnostic says so.
    let result = against(&policy, &hinted, &plain);
    assert_eq!(result.verdict, Verdict::Pass);
    let document = serde_json::to_value(&result).unwrap();
    assert_eq!(
        document["baseline"]["diagnostics"],
        json!([{
            "code": "column_type_changed",
            "column": "id",
            "data_type": {"a": "integer", "b": "identifier"},
            "reason": "setting_changed",
            "setting": "identifier_columns",
            "message": "this column holds values on both sides, and its inferred type differs; \
                        the identifier hint, which sets the type, is not shown to be the same \
                        on both sides",
        }])
    );

    // A baseline from before 0.10 recorded no hints, so the hint cannot be
    // shown to be the same.
    let mut summary: Value = serde_json::from_str(&plain.summary_json().unwrap()).unwrap();
    summary.as_object_mut().unwrap().remove("schema_version");
    let old = ReportSide::from_summary_json(&summary.to_string()).unwrap();
    let document = serde_json::to_value(policy.evaluate_against(&hinted, &old).unwrap()).unwrap();
    assert_eq!(
        document["baseline"]["diagnostics"][0]["reason"],
        json!("setting_unrecorded")
    );
}

#[test]
fn a_baseline_that_typed_a_column_from_its_sample_holds_the_type_following_scores_open() {
    // A 0.14 report kept a 10,000-value sample of each column past that size
    // and typed and classified the column from it, recording no
    // `value_facts` (#788). Its `type_homogeneity` then classified fewer
    // values than the column holds, which is what says the type may have
    // come from a sample. The scores whose checks follow the type go
    // unevaluated against it; the others are still decided. The same
    // baseline with a classification over every value typed the column from
    // every value, and decides every score.
    let sampled_age: String = std::iter::once("id,age\n".to_string())
        .chain((0..12_000).map(|row| format!("{row},{}\n", 10 + row % 97)))
        .collect();
    let report = profile(&sampled_age);
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    let mut legacy = summary.clone();
    legacy["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    let mut sampled = legacy.clone();
    let amount = sampled["columns"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|column| column["name"] == "age")
        .unwrap();
    assert_eq!(amount["type_homogeneity"]["numeric"], 12_000);
    amount["type_homogeneity"]["numeric"] = json!(10_000);

    let policy = || {
        QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
            .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
            .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0)
    };
    let against = |baseline: &Value| {
        let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
        policy().evaluate_against(&report, &side).unwrap()
    };

    let held = against(&sampled);
    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("consistency")),
        (CheckCode::MaxDimensionScoreDrop, Some("accuracy")),
    ] {
        assert!(
            matches!(
                reason(check(&held, code, subject)),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {:#?}",
            check(&held, code, subject)
        );
    }
    for decided in ["completeness", "uniqueness"] {
        assert_eq!(
            check(&held, CheckCode::MaxDimensionScoreDrop, Some(decided)).status,
            CheckStatus::Passed,
            "{decided}"
        );
    }

    // The sampled scores may leave a drop open for their interval, but no
    // check waits on a definition.
    let every_value = against(&legacy);
    for check in &every_value.checks {
        assert!(
            !matches!(
                reason(check),
                Some(NotEvaluated::DefinitionNotComparable { .. })
            ),
            "{check:#?}"
        );
    }
}

#[test]
fn a_baseline_that_typed_numbers_as_codes_for_one_zero_padded_value_holds_them_open() {
    // Through 0.14 one zero-padded value made a column of numbers digit
    // codes, typed text, however few values the column held; `value_facts`
    // needs 1% of them (#788). 200 integers with one `007` are 0.5%: an
    // integer column now, text in a 0.14 baseline whose sample held every
    // value. The scores whose checks follow the type go unevaluated against
    // it. The same baseline typed as the report types it decides them.
    let csv: String = std::iter::once("id,amount\n".to_string())
        .chain((0..200).map(|row| {
            let amount = if row == 150 {
                "007".to_string()
            } else {
                (10 + row % 7).to_string()
            };
            format!("{row},{amount}\n")
        }))
        .collect();
    let report = profile(&csv);
    let amount = report
        .column_profiles
        .iter()
        .find(|column| column.name == "amount")
        .unwrap();
    assert_eq!(
        (&amount.data_type, amount.zero_padded_count),
        (&dataprof::DataType::Integer, Some(1))
    );

    let mut legacy: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    legacy["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    let mut as_codes = legacy.clone();
    let column = as_codes["columns"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|column| column["name"] == "amount")
        .unwrap();
    column["data_type"] = json!("string");

    let against = |baseline: &Value| {
        let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
        QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
            .evaluate_against(&report, &side)
            .unwrap()
    };
    let held = against(&as_codes);
    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("consistency")),
    ] {
        assert!(
            matches!(
                reason(check(&held, code, subject)),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {:#?}",
            check(&held, code, subject)
        );
    }
    assert_eq!(
        check(
            &held,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed
    );
    for check in &against(&legacy).checks {
        assert_eq!(check.status, CheckStatus::Passed, "{check:#?}");
    }
}

#[test]
fn a_baseline_that_scored_a_date_named_column_as_codes_holds_consistency_open() {
    // The share rule also decides whether a text column named for dates is
    // scored as digit codes, by its largest lexical class, or held to dates
    // (#814), without retyping it (#788). `event_date` with 199 `12`s, one
    // `007` and 100 words scored 66.67 as codes in 0.14 and 0.0 now, so a
    // 0.14 baseline leaves consistency and the overall score unevaluated. A
    // date-named text column with no numbers scores the same either way.
    let values: Vec<&str> = std::iter::repeat_n("12", 199)
        .chain(["007"])
        .chain(std::iter::repeat_n("junk", 100))
        .collect();
    let csv = format!("event_date,note\n{}", {
        let mut rows = String::new();
        for (row, value) in values.iter().enumerate() {
            rows.push_str(&format!("{value},n{row}\n"));
        }
        rows
    });
    let words = format!(
        "event_date,note\n{}",
        (0..300)
            .map(|row| format!("soon,n{row}\n"))
            .collect::<String>()
    );
    let against_legacy = |text: &str| {
        let report = profile(text);
        let mut legacy: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        legacy["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("value_facts")
            .expect("reports record value_facts");
        let side = ReportSide::from_summary_json(&legacy.to_string()).unwrap();
        QualityPolicy::new()
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
            .evaluate_against(&report, &side)
            .unwrap()
    };

    let held = against_legacy(&csv);
    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("consistency")),
    ] {
        assert!(
            matches!(
                reason(check(&held, code, subject)),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {:#?}",
            check(&held, code, subject)
        );
    }
    for check in &against_legacy(&words).checks {
        assert_eq!(check.status, CheckStatus::Passed, "{check:#?}");
    }
}

#[test]
fn a_0_14_baseline_with_sampled_consistency_precision_is_definition_not_comparable() {
    // A sampled 0.14 baseline can move on consistency and precision.
    let csv: String = std::iter::once("id,amount\n".to_string())
        .chain((0..12_000).map(|row| {
            let amount = if row >= 11_000 { "12.3456" } else { "12.34" };
            format!("{row},{amount}\n")
        }))
        .collect();
    let report = profile(&csv);
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();

    let mut baseline = summary;
    baseline["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    // Emulate a 0.14 baseline where consistency and precision were
    // sampled (and happened to score 100.0 on the sample).
    baseline["quality"]["exact_dimensions"] = json!(["completeness", "duplicate_rows"]);
    baseline["quality"]["sampled_dimensions"] =
        json!(["consistency", "accuracy", "validity", "precision"]);
    baseline["quality"]["dimension_scores"]["precision"] = json!(100.0);
    baseline["quality"]["overall_score"] = json!(100.0);

    let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
    let result = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .max_dimension_score_drop(QualityDimension::Precision, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .evaluate_against(&report, &side)
        .unwrap();

    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("consistency")),
        (CheckCode::MaxDimensionScoreDrop, Some("precision")),
    ] {
        let c = check(&result, code, subject);
        assert!(
            matches!(
                reason(c),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {c:#?}"
        );
    }
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed,
        "completeness"
    );
}

#[test]
fn a_0_14_baseline_with_sampled_accuracy_rules_is_definition_not_comparable() {
    // A sampled 0.14 baseline can move on accuracy range and sign rules.
    let csv: String = std::iter::once("id,customer_age\n".to_string())
        .chain((0..12_000).map(|row| {
            let age = if row >= 11_000 { "-5" } else { "30" };
            format!("{row},{age}\n")
        }))
        .collect();
    let report = profile(&csv);
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();

    let mut baseline = summary;
    baseline["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    baseline["quality"]["exact_dimensions"] =
        json!(["completeness", "consistency", "duplicate_rows", "precision"]);
    baseline["quality"]["sampled_dimensions"] = json!(["accuracy", "validity"]);
    baseline["quality"]["dimension_scores"]["accuracy"] = json!(100.0);
    baseline["quality"]["overall_score"] = json!(100.0);

    let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
    let result = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .evaluate_against(&report, &side)
        .unwrap();

    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("accuracy")),
    ] {
        let c = check(&result, code, subject);
        assert!(
            matches!(
                reason(c),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {c:#?}"
        );
    }
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed,
        "completeness"
    );
}

#[test]
fn a_0_14_baseline_with_timeliness_is_definition_not_comparable() {
    // A 0.14 baseline used a different reader for timeliness and sampled dates.
    let csv_text: String = std::iter::once("id,start_date,end_date\n".to_string())
        .chain((0..12_000).map(|row| {
            if row == 0 {
                format!("{row},,2024-02-01\n")
            } else if row >= 11_000 {
                format!("{row},2029-01-01,2024-01-01\n")
            } else {
                format!("{row},2024-01-01,2024-02-01\n")
            }
        }))
        .collect();
    let file = csv(&csv_text);
    let report = Profiler::new()
        .reference_date(chrono::NaiveDate::from_ymd_opt(2024, 6, 1).unwrap())
        .analyze_file(file.path())
        .unwrap();
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();

    let mut baseline = summary;
    baseline["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    baseline["quality"]["exact_dimensions"] =
        json!(["completeness", "consistency", "duplicate_rows", "precision"]);
    baseline["quality"]["sampled_dimensions"] = json!(["accuracy", "timeliness", "validity"]);
    baseline["quality"]["dimension_scores"]["timeliness"] = json!(100.0);
    baseline["quality"]["overall_score"] = json!(100.0);

    let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
    let result = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Timeliness, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .evaluate_against(&report, &side)
        .unwrap();

    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("timeliness")),
    ] {
        let c = check(&result, code, subject);
        assert!(
            matches!(
                reason(c),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. }) if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {c:#?}"
        );
    }
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed,
        "completeness"
    );
}

#[test]
fn a_0_14_baseline_with_sampled_validity_is_definition_not_comparable() {
    // Sampled validity affects its own bounds and the shared error budget.
    let csv_text: String = std::iter::once("amount,email,note\n".to_string())
        .chain((0..12_000).map(|row| {
            let amount = if row % 100 == 0 {
                10_000 + row
            } else {
                10 + (row % 50)
            };
            let email = if row % 50 == 0 {
                "bad".to_string()
            } else {
                format!("u{row}@example.com")
            };
            format!("{amount},{email},note_{row}\n")
        }))
        .collect();
    let file = csv(&csv_text);
    let report = Profiler::new().analyze_file(file.path()).unwrap();
    let mut baseline: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    baseline["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts")
        .expect("reports record value_facts");
    baseline["quality"]["dimension_scores"]["accuracy"] = json!(100.0);
    baseline["quality"]["dimension_scores"]["validity"] = json!(100.0);
    baseline["quality"]["sampled_dimensions"] = json!(["accuracy", "validity"]);
    baseline["quality"]["exact_dimensions"]
        .as_array_mut()
        .unwrap()
        .retain(|component| component != "validity");
    baseline["quality"]["overall_score"] = json!(100.0);

    let side = ReportSide::from_summary_json(&baseline.to_string()).unwrap();
    let result = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Accuracy, 0.0)
        .max_dimension_score_drop(QualityDimension::Validity, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .evaluate_against(&report, &side)
        .unwrap();

    for (code, subject) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (CheckCode::MaxDimensionScoreDrop, Some("accuracy")),
        (CheckCode::MaxDimensionScoreDrop, Some("validity")),
    ] {
        let c = check(&result, code, subject);
        assert!(
            matches!(
                reason(c),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "value_facts"
            ),
            "{code:?} {subject:?}: {c:#?}"
        );
    }
    assert_eq!(
        check(
            &result,
            CheckCode::MaxDimensionScoreDrop,
            Some("completeness")
        )
        .status,
        CheckStatus::Passed,
    );
}
