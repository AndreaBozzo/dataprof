//! A baseline saved before JSON numbers were read from their literal digits
//! (#1166) is not comparable on the rules that read them (#1243).
//!
//! `python/tests/test_json_number_reading.py` is the Python twin.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, GateResult, NotEvaluated, ProfileReport, Profiler,
    QualityDimension, QualityPolicy, ReportSide, Verdict,
};

/// The bytes `tests/fixtures/json_number_reading_0_13_1.report.json` was
/// profiled from with the published 0.13.1 wheel. 0.13.1 read the three long
/// amounts as one `f64` with no decimals, so it scored precision 100 and found
/// two duplicate rows; their digits score precision 75 and no duplicates. It
/// read `w` as `1e+20`, where its digits carry a decimal point beside the
/// comma of `1,2`, a mixed-separator violation: consistency 91.67, then 83.33.
const BATCH: &str = concat!(
    "{\"amount\":1000000000000000.01,\"n\":1,\"w\":100000000000000000000.0001}\n",
    "{\"amount\":1000000000000000.02,\"n\":1,\"w\":100000000000000000000.0001}\n",
    "{\"amount\":1000000000000000.03,\"n\":1,\"w\":100000000000000000000.0001}\n",
    "{\"amount\":7,\"n\":2,\"w\":\"1,2\"}\n",
);
const READING: [QualityDimension; 3] = [
    QualityDimension::Consistency,
    QualityDimension::Precision,
    QualityDimension::Uniqueness,
];
const DECIDED: [QualityDimension; 1] = [QualityDimension::Completeness];

fn profile() -> ProfileReport {
    let mut file = tempfile::Builder::new()
        .suffix(".jsonl")
        .tempfile()
        .unwrap();
    file.write_all(BATCH.as_bytes()).unwrap();
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn gate(report: &ProfileReport, baseline: &ProfileReport) -> GateResult {
    READING
        .iter()
        .chain(&DECIDED)
        .chain(&[QualityDimension::Accuracy])
        .fold(
            QualityPolicy::new().max_quality_score_drop(0.0),
            |policy, &dimension| policy.max_dimension_score_drop(dimension, 0.0),
        )
        .evaluate_against(report, &ReportSide::from_report(baseline))
        .unwrap()
}

fn check(result: &GateResult, code: CheckCode, dimension: Option<QualityDimension>) -> &Check {
    result
        .checks
        .iter()
        .find(|check| check.code == code && check.dimension == dimension)
        .unwrap_or_else(|| panic!("no {code} check for {dimension:?}"))
}

fn not_comparable_on(check: &Check) -> Option<&str> {
    match check.not_evaluated() {
        Some(NotEvaluated::DefinitionNotComparable { definition, .. }) => Some(definition),
        _ => None,
    }
}

#[test]
fn a_0_13_1_baseline_leaves_the_rules_reading_json_numbers_not_comparable() {
    let baseline: ProfileReport = serde_json::from_str(
        &std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/json_number_reading_0_13_1.report.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let report = profile();
    // The fixture is what the issue describes: the same bytes, scored
    // differently on consistency, precision and uniqueness. Compared as
    // serialized, at two decimals: the baseline was read from its document.
    let score = |report: &ProfileReport, dimension: QualityDimension| {
        report
            .quality
            .as_ref()
            .and_then(|quality| quality.scores().dimension_scores[&dimension.to_string()])
            .map(|score| (score * 100.0).round() / 100.0)
    };
    assert_eq!(score(&baseline, QualityDimension::Consistency), Some(91.67));
    assert_eq!(score(&report, QualityDimension::Consistency), Some(83.33));
    assert_eq!(score(&baseline, QualityDimension::Precision), Some(100.0));
    // Precision is now diagnostic-only (`dimension_scores.precision` is `None`),
    // while `decimal_places_consistency` still differs (100.0 vs 75.0).
    assert_eq!(score(&report, QualityDimension::Precision), None);
    let report_precision = report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.precision.as_ref())
        .expect("precision diagnostic metrics");
    assert_eq!(
        (report_precision.decimal_places_consistency * 100.0).round() / 100.0,
        75.0
    );
    assert_eq!(score(&baseline, QualityDimension::Uniqueness), Some(50.0));
    assert_eq!(score(&report, QualityDimension::Uniqueness), Some(100.0));

    let result = gate(&report, &baseline);
    let mut wrong = Vec::new();
    for dimension in READING {
        let check = check(&result, CheckCode::MaxDimensionScoreDrop, Some(dimension));
        if not_comparable_on(check) != Some("json_number_reading") {
            wrong.push(format!("{dimension}: {check:?}"));
        }
    }
    // 0.13.1 records neither definition, and these rules name the first one
    // they read, accuracy_comparison (#1237).
    for (code, dimension) in [
        (CheckCode::MaxQualityScoreDrop, None),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Accuracy),
        ),
    ] {
        let check = check(&result, code, dimension);
        if not_comparable_on(check).is_none() {
            wrong.push(format!("{code} {dimension:?}: {check:?}"));
        }
    }
    for dimension in DECIDED {
        let check = check(&result, CheckCode::MaxDimensionScoreDrop, Some(dimension));
        // 0.13.1 also predates `completeness_scoring` (cell share only vs cell+row average).
        if not_comparable_on(check) != Some("completeness_scoring") {
            wrong.push(format!("{dimension}: {check:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(result.verdict, Verdict::Inconclusive);
}

#[test]
fn a_baseline_from_the_same_build_decides_the_rules_reading_json_numbers() {
    let baseline = profile();
    let result = gate(&profile(), &baseline);
    for check in &result.checks {
        if matches!(
            check.dimension,
            Some(QualityDimension::Precision | QualityDimension::Accuracy)
        ) {
            // Precision and rule-free accuracy are diagnostic-only (no score on either side).
            assert_eq!(
                check.status,
                CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
                "{check:?}"
            );
        } else {
            assert_eq!(check.status, CheckStatus::Passed, "{check:?}");
        }
    }
    assert_eq!(result.verdict, Verdict::Inconclusive);
}
