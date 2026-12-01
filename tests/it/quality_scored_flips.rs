//! Guards for quality step 4 (`scored` flips and column restrictions).
//!
//! Python twin: `python/tests/test_quality_scored_flips.py`.

use std::io::Write;

use chrono::NaiveDate;
use dataprof::{
    AccuracyScoring, CheckCode, CheckStatus, CompletenessScoring, EngineType, Evidence,
    MetricConfidence, NotEvaluated, PolicyScope, PrecisionScoring, ProfileReport, Profiler,
    QualityDimension, QualityPolicy, ReportSide, TimelinessStaleness, Verdict,
};
use serde_json::Value;
use tempfile::NamedTempFile;

const REFERENCE: &str = "2026-11-22";

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn write_csv(contents: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn historical_hire_date_csv() -> String {
    let mut csv = String::from("id,name,hire_date\n");
    for i in 0..1_000usize {
        csv.push_str(&format!(
            "{i},name{i},2019-{:02}-{:02}\n",
            1 + i % 12,
            1 + i % 28
        ));
    }
    csv
}

#[test]
fn timeliness_staleness_counts_only_on_declared_temporal_columns() {
    let file = write_csv(&historical_hire_date_csv());

    // Inferred date column (cases.py: "healthy, historical hire_date"): no staleness penalty.
    let inferred = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();
    let quality = inferred.quality.as_ref().unwrap();
    let timeliness = quality.metrics.timeliness.as_ref().unwrap();
    assert_eq!(quality.scores().dimension_scores["timeliness"], Some(100.0));
    assert_eq!(timeliness.stale_data_ratio, 0.0);
    let contribs = timeliness.contributions.as_deref().unwrap();
    assert!(
        !contribs.iter().any(|c| c.component == "stale_dates"),
        "inferred hire_date must not emit stale_dates: {contribs:?}"
    );
    assert!(
        contribs.iter().any(|c| c.component == "future_dates"
            && c.checked == 1_000
            && c.failing == 0
            && c.scored),
        "inferred hire_date must still check future_dates: {contribs:?}"
    );
    assert_eq!(
        inferred
            .metric_semantics
            .as_ref()
            .and_then(|s| s.timeliness_staleness),
        Some(TimelinessStaleness::DeclaredOnly)
    );

    // Declaring `hire_date` in `temporal_columns` enables staleness checking.
    let declared = Profiler::new()
        .temporal_columns(vec!["hire_date".to_string()])
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();
    let d_quality = declared.quality.as_ref().unwrap();
    let d_timeliness = d_quality.metrics.timeliness.as_ref().unwrap();
    assert_eq!(d_quality.scores().dimension_scores["timeliness"], Some(0.0));
    assert_eq!(d_timeliness.stale_data_ratio, 100.0);
    let d_contribs = d_timeliness.contributions.as_deref().unwrap();
    let stale = d_contribs
        .iter()
        .find(|c| c.component == "stale_dates" && c.column.as_deref() == Some("hire_date"))
        .expect("declared hire_date must emit stale_dates");
    assert_eq!(
        (stale.checked, stale.failing, stale.scored),
        (1_000, 1_000, true)
    );

    // Future dates and ordering still apply to inferred date columns.
    let ordering_csv = concat!(
        "start_date,end_date\n",
        "2024-01-10,2024-01-20\n",
        "2024-02-10,2024-02-20\n",
        "2024-03-10,2024-03-01\n",
        "2029-01-01,2029-01-10\n",
    );
    let ordering_file = write_csv(ordering_csv);
    let ordering_report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(ordering_file.path())
        .unwrap();
    let o_timeliness = ordering_report
        .quality
        .as_ref()
        .unwrap()
        .metrics
        .timeliness
        .as_ref()
        .unwrap();
    assert_eq!(o_timeliness.future_dates_count, 2);
    assert_eq!(o_timeliness.temporal_violations, 1);
    assert_eq!(o_timeliness.stale_data_ratio, 0.0);
    assert!(
        ordering_report
            .quality
            .as_ref()
            .unwrap()
            .scores()
            .dimension_scores["timeliness"]
            .unwrap()
            < 100.0
    );
}

#[test]
fn inferred_invalid_dates_move_to_consistency() {
    let csv = concat!(
        "observed_on\n",
        "2024-01-01\n",
        "2024-02-02\n",
        "2024-03-03\n",
        "2024-04-04\n",
        "2024-05-05\n",
        "2024-06-06\n",
        "2024-07-07\n",
        "2024-08-08\n",
        "2024-09-09\n",
        "2024-13-45\n",
    );
    let file = write_csv(csv);
    let report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();
    let quality = report.quality.as_ref().unwrap();
    let timeliness = quality.metrics.timeliness.as_ref().unwrap();
    assert_eq!(timeliness.invalid_date_values, 0);
    assert_eq!(quality.scores().dimension_scores["timeliness"], Some(100.0));
    assert!(
        !timeliness
            .contributions
            .as_deref()
            .unwrap()
            .iter()
            .any(|c| c.component == "invalid_dates")
    );

    let consistency = quality.metrics.consistency.as_ref().unwrap();
    let invalid = consistency
        .contributions
        .as_deref()
        .unwrap()
        .iter()
        .find(|c| c.component == "invalid_dates" && c.column.as_deref() == Some("observed_on"))
        .expect("inferred Date column must emit invalid_dates in consistency");
    assert_eq!(
        (invalid.checked, invalid.failing, invalid.scored),
        (10, 1, true)
    );
    assert_eq!(consistency.format_violations, 1);
    assert_eq!(quality.scores().dimension_scores["consistency"], Some(90.0));
}

#[test]
fn timeliness_staleness_definition_guards_baseline_comparisons() {
    let file = write_csv(&historical_hire_date_csv());
    let current = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();

    let mut legacy_doc: Value = serde_json::to_value(&current).unwrap();
    legacy_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("timeliness_staleness");
    let legacy: ProfileReport = serde_json::from_value(legacy_doc).unwrap();

    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Timeliness, 0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0);
    let gate = policy
        .evaluate_against(&current, &ReportSide::from_report(&legacy))
        .unwrap();

    for code in [
        (CheckCode::MaxQualityScoreDrop, None),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Timeliness),
        ),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Consistency),
        ),
    ] {
        let check = gate
            .checks
            .iter()
            .find(|c| c.code == code.0 && c.dimension == code.1)
            .unwrap();
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "timeliness_staleness"
            ),
            "expected definition_not_comparable for {code:?}, got {:?}",
            check.status
        );
    }
}

#[test]
fn precision_is_diagnostic_only_and_keeps_trailing_zeros() {
    // cases.py: "healthy reference" (2-decimal currency amounts like 10.00, 10.10, ...).
    let mut currency_csv = String::from("id,name,amount,ordered_at\n");
    for i in 0..1_000usize {
        currency_csv.push_str(&format!(
            "{i},name{i},{}.{:02},2026-11-{:02}\n",
            10 + i % 50,
            i % 100,
            1 + i % 20
        ));
    }
    let currency_file = write_csv(&currency_csv);
    let currency = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(currency_file.path())
        .unwrap();
    let q = currency.quality.as_ref().unwrap();
    let p = q.metrics.precision.as_ref().unwrap();
    assert_eq!(p.numeric_values_checked, 1_000);
    assert_eq!(p.inconsistent_precision_values, 0);
    assert_eq!(p.decimal_places_consistency, 100.0);
    let p_contribs = p.contributions.as_deref().unwrap();
    assert_eq!(p_contribs.len(), 1);
    assert_eq!(p_contribs[0].component, "decimal_scale");
    assert!(!p_contribs[0].scored);
    assert_eq!(p_contribs[0].failing, 0);
    assert_eq!(q.scores().dimension_scores["precision"], None);
    assert!(
        !q.metrics
            .assessed_dimensions()
            .contains(&QualityDimension::Precision)
    );
    assert_eq!(q.score(), Some(100.0));
    assert_eq!(
        currency
            .metric_semantics
            .as_ref()
            .and_then(|s| s.precision_scoring),
        Some(PrecisionScoring::DiagnosticLiteralScale)
    );

    // cases.py: "healthy, varying decimals" — diagnostic reports inconsistency, overall stays 100.
    let choices = ["12.5", "12.25", "13", "12.125", "11.75"];
    let mut varying_csv = String::from("id,weight_kg\n");
    for i in 0..1_000usize {
        varying_csv.push_str(&format!("{i},{}\n", choices[i % choices.len()]));
    }
    let varying_file = write_csv(&varying_csv);
    let varying = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(varying_file.path())
        .unwrap();
    let vq = varying.quality.as_ref().unwrap();
    let vp = vq.metrics.precision.as_ref().unwrap();
    assert_eq!(vp.numeric_values_checked, 1_000);
    assert_eq!(vp.inconsistent_precision_values, 600);
    assert_eq!(vp.decimal_places_consistency, 40.0);
    assert_eq!(vq.scores().dimension_scores["precision"], None);
    assert!(
        !vq.metrics
            .assessed_dimensions()
            .contains(&QualityDimension::Precision)
    );
    assert_eq!(vq.score(), Some(100.0));

    // Gate failure messages must not cite unscored `decimal_scale` as a deduction.
    let mut failing_csv = String::from("id,weight_kg\n");
    for i in 0..100usize {
        let id = if i < 10 { "" } else { "1" };
        failing_csv.push_str(&format!("{id},{}\n", choices[i % choices.len()]));
    }
    let failing_file = write_csv(&failing_csv);
    let failing_report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(failing_file.path())
        .unwrap();
    let gate = QualityPolicy::new()
        .min_quality_score(99.9)
        .evaluate(&failing_report)
        .unwrap();
    let check = gate
        .checks
        .iter()
        .find(|c| c.code == CheckCode::MinQualityScore)
        .unwrap();
    assert!(!check.message.contains("weight_kg"), "{}", check.message);
    assert!(
        !check.message.contains("dominant scale"),
        "{}",
        check.message
    );
}

#[test]
fn precision_scoring_definition_guards_baseline_comparisons() {
    let csv = "id,amount\n1,12.50\n2,13.45\n3,14.00\n4,15.20\n";
    let file = write_csv(csv);
    let current = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();

    // Simulate a 0.14 baseline where precision had a score and no `precision_scoring` definition.
    let mut legacy_doc: Value = serde_json::to_value(&current).unwrap();
    legacy_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("precision_scoring");
    legacy_doc["quality"]["metrics"]["precision"]
        .as_object_mut()
        .unwrap()
        .remove("contributions");
    legacy_doc["quality"]["scores"]["dimension_scores"]["precision"] = serde_json::json!(90.0);
    let legacy: ProfileReport = serde_json::from_value(legacy_doc).unwrap();

    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Precision, 0.0);
    let gate = policy
        .evaluate_against(&current, &ReportSide::from_report(&legacy))
        .unwrap();

    for key in [
        (CheckCode::MaxQualityScoreDrop, None),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Precision),
        ),
    ] {
        let check = gate
            .checks
            .iter()
            .find(|c| c.code == key.0 && c.dimension == key.1)
            .unwrap();
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "precision_scoring"
            ),
            "expected definition_not_comparable(precision_scoring) for {key:?}, got {:?}",
            check.status
        );
    }
}

#[test]
fn accuracy_outliers_are_diagnostic_only_and_rules_drive_score() {
    // cases.py: "healthy, heavy-tailed amounts" — outliers reported, not deducted.
    let mut heavy_csv = String::from("id,amount\n");
    for i in 0..1_000usize {
        let amount = if i % 10 == 0 {
            format!("{}.00", 500 + i)
        } else {
            format!("{}.{:02}", 10 + i % 15, i % 100)
        };
        heavy_csv.push_str(&format!("{i},{amount}\n"));
    }
    let heavy_file = write_csv(&heavy_csv);
    let heavy = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(heavy_file.path())
        .unwrap();
    let hq = heavy.quality.as_ref().unwrap();
    let ha = hq.metrics.accuracy.as_ref().unwrap();
    assert!(ha.outlier_values_checked.unwrap_or(0) > 0);
    assert!(ha.outlier_ratio > 0.0);
    let h_contribs = ha.contributions.as_deref().unwrap();
    assert!(
        h_contribs
            .iter()
            .all(|c| c.component == "outliers" && !c.scored)
    );
    assert_eq!(hq.scores().dimension_scores["accuracy"], None);
    assert!(
        !hq.metrics
            .assessed_dimensions()
            .contains(&QualityDimension::Accuracy)
    );
    assert_eq!(hq.score(), Some(100.0));
    assert_eq!(
        heavy
            .metric_semantics
            .as_ref()
            .and_then(|s| s.accuracy_scoring),
        Some(AccuracyScoring::RulesOnly)
    );

    // cases.py: "corrupt, 20% negative age" — range rule scores 80.0.
    let mut age_csv = String::from("id,age\n");
    for i in 0..1_000usize {
        let age = if i % 5 == 0 {
            -1 - (i % 10) as i64
        } else {
            20 + (i % 60) as i64
        };
        age_csv.push_str(&format!("{i},{age}\n"));
    }
    let age_file = write_csv(&age_csv);
    let age_report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(age_file.path())
        .unwrap();
    let aq = age_report.quality.as_ref().unwrap();
    assert_eq!(aq.scores().dimension_scores["accuracy"], Some(80.0));
    let a_contribs = aq
        .metrics
        .accuracy
        .as_ref()
        .unwrap()
        .contributions
        .as_deref()
        .unwrap();
    let range = a_contribs
        .iter()
        .find(|c| c.component == "range_rule" && c.column.as_deref() == Some("age"))
        .expect("range_rule contribution");
    assert_eq!(
        (range.checked, range.failing, range.scored),
        (1_000, 200, true)
    );
    assert!(
        a_contribs
            .iter()
            .filter(|c| c.component == "outliers")
            .all(|c| !c.scored)
    );

    // Gate failure messages do not present unscored `outliers` as a score deduction.
    let mut failing_csv = String::from("id,amount\n");
    for i in 0..100usize {
        let id = if i < 10 { String::new() } else { i.to_string() };
        let amount = if i % 10 == 0 {
            format!("{}.00", 5000 + i)
        } else {
            format!("{}.00", 10 + i % 5)
        };
        failing_csv.push_str(&format!("{id},{amount}\n"));
    }
    let failing_file = write_csv(&failing_csv);
    let failing_report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(failing_file.path())
        .unwrap();
    let gate = QualityPolicy::new()
        .min_quality_score(99.9)
        .evaluate(&failing_report)
        .unwrap();
    let check = gate
        .checks
        .iter()
        .find(|c| c.code == CheckCode::MinQualityScore)
        .unwrap();
    assert!(!check.message.contains("outlier"), "{}", check.message);
}

#[test]
fn accuracy_scoring_definition_guards_baseline_comparisons() {
    let mut csv = String::from("id,amount\n");
    for i in 0..20usize {
        let amount = if i == 0 { 10_000 } else { 10 + (i % 5) };
        csv.push_str(&format!("{i},{amount}\n"));
    }
    let file = write_csv(&csv);
    let current = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();

    // Simulate a 0.14 baseline where outliers were scored and `accuracy_scoring` was absent.
    let mut legacy_doc: Value = serde_json::to_value(&current).unwrap();
    legacy_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("accuracy_scoring");
    legacy_doc["quality"]["metrics"]["accuracy"]
        .as_object_mut()
        .unwrap()
        .remove("contributions");
    legacy_doc["quality"]["scores"]["dimension_scores"]["accuracy"] = serde_json::json!(95.0);
    let legacy: ProfileReport = serde_json::from_value(legacy_doc).unwrap();

    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Accuracy, 0.0);
    let gate = policy
        .evaluate_against(&current, &ReportSide::from_report(&legacy))
        .unwrap();
    for key in [
        (CheckCode::MaxQualityScoreDrop, None),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Accuracy),
        ),
    ] {
        let check = gate
            .checks
            .iter()
            .find(|c| c.code == key.0 && c.dimension == key.1)
            .unwrap();
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "accuracy_scoring"
            ),
            "expected definition_not_comparable(accuracy_scoring) for {key:?}, got {:?}",
            check.status
        );
    }
}

#[test]
fn completeness_scores_cell_share_only_and_keeps_incomplete_rows_diagnostic() {
    // cases.py: "healthy, optional column 60% empty" — 10 columns, coupon 60% null.
    let mut csv = String::from("id,c0,c1,c2,c3,c4,c5,c6,c7,coupon\n");
    for i in 0..1_000usize {
        let coupon = if i % 10 < 6 { "" } else { "SAVE10" };
        csv.push_str(&format!(
            "{i},v{i},v{i},v{i},v{i},v{i},v{i},v{i},v{i},{coupon}\n"
        ));
    }
    let file = write_csv(&csv);
    let report = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();
    let q = report.quality.as_ref().unwrap();
    let c = q.metrics.completeness.as_ref().unwrap();
    assert_eq!((c.missing_values_ratio * 100.0).round() / 100.0, 6.0);
    assert_eq!((c.complete_records_ratio * 100.0).round() / 100.0, 40.0);
    // Cell share only: 100 - 6 = 94.0 (not (94 + 40)/2 = 67.0).
    assert_eq!(q.scores().dimension_scores["completeness"], Some(94.0));
    let contribs = c.contributions.as_deref().unwrap();
    let incomplete = contribs
        .iter()
        .find(|e| e.component == "incomplete_rows")
        .expect("incomplete_rows contribution");
    assert_eq!(
        (incomplete.checked, incomplete.failing, incomplete.scored),
        (1_000, 600, false)
    );
    let coupon = contribs
        .iter()
        .find(|e| e.component == "null_cells" && e.column.as_deref() == Some("coupon"))
        .expect("coupon null_cells contribution");
    assert_eq!(
        (coupon.checked, coupon.failing, coupon.scored),
        (1_000, 600, true)
    );
    assert_eq!(
        report
            .metric_semantics
            .as_ref()
            .and_then(|s| s.completeness_scoring),
        Some(CompletenessScoring::CellShare)
    );

    // Gate failure messages do not cite unscored `incomplete_rows` as a deduction.
    let gate = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Completeness, 99.0)
        .evaluate(&report)
        .unwrap();
    let check = gate
        .checks
        .iter()
        .find(|c| c.code == CheckCode::MinDimensionScore)
        .unwrap();
    assert!(check.message.contains("coupon"), "{}", check.message);
    assert!(
        !check.message.contains("incomplete rows"),
        "{}",
        check.message
    );
}

#[test]
fn completeness_scoring_definition_guards_baseline_comparisons() {
    let csv = "id,c0,coupon\n1,a,\n2,b,SAVE10\n3,c,\n4,d,SAVE10\n";
    let file = write_csv(csv);
    let current = Profiler::new()
        .reference_date(day(REFERENCE))
        .analyze_file(file.path())
        .unwrap();

    let mut legacy_doc: Value = serde_json::to_value(&current).unwrap();
    legacy_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("completeness_scoring");
    legacy_doc["quality"]["metrics"]["completeness"]
        .as_object_mut()
        .unwrap()
        .remove("contributions");
    legacy_doc["quality"]
        .as_object_mut()
        .unwrap()
        .remove("scores");
    let legacy: ProfileReport = serde_json::from_value(legacy_doc).unwrap();

    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0);
    let gate = policy
        .evaluate_against(&current, &ReportSide::from_report(&legacy))
        .unwrap();
    for key in [
        (CheckCode::MaxQualityScoreDrop, None),
        (
            CheckCode::MaxDimensionScoreDrop,
            Some(QualityDimension::Completeness),
        ),
    ] {
        let check = gate
            .checks
            .iter()
            .find(|c| c.code == key.0 && c.dimension == key.1)
            .unwrap();
        assert!(
            matches!(
                check.not_evaluated(),
                Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                    if definition == "completeness_scoring"
            ),
            "expected definition_not_comparable(completeness_scoring) for {key:?}, got {:?}",
            check.status
        );
    }
}

#[test]
fn proposal_6_severity_order_holds_for_step4_cases() {
    // Proposal 6 severity-order guard across all cases fixed by step 4.
    // The two 0.16.0 per-column-scoring cases (`corrupt, customer_id all C001`
    // and `corrupt, order_id reused 40%`) stay out of this assertion.
    let score_csv = |csv: &str| -> f64 {
        let file = write_csv(csv);
        let report = Profiler::new()
            .reference_date(day(REFERENCE))
            .analyze_file(file.path())
            .unwrap();
        let raw = report.quality.as_ref().unwrap().score().unwrap();
        (raw * 100.0).round() / 100.0
    };

    let healthy_ref = {
        let mut s = String::from("id,name,amount,ordered_at\n");
        for i in 0..1_000usize {
            s.push_str(&format!(
                "{i},name{i},{}.{:02},2026-11-{:02}\n",
                10 + i % 50,
                i % 100,
                1 + i % 20
            ));
        }
        score_csv(&s)
    };
    let healthy_hire = {
        let mut s = String::from("id,name,hire_date\n");
        for i in 0..1_000usize {
            s.push_str(&format!(
                "{i},name{i},2019-{:02}-{:02}\n",
                1 + i % 12,
                1 + i % 28
            ));
        }
        score_csv(&s)
    };
    let healthy_optional = {
        let mut s = String::from("id,c0,c1,c2,c3,c4,c5,c6,c7,coupon\n");
        for i in 0..1_000usize {
            let coupon = if i % 10 < 6 { "" } else { "SAVE10" };
            s.push_str(&format!(
                "{i},v{i},v{i},v{i},v{i},v{i},v{i},v{i},v{i},{coupon}\n"
            ));
        }
        score_csv(&s)
    };
    let healthy_heavy = {
        let mut s = String::from("id,amount\n");
        for i in 0..1_000usize {
            let amt = if i % 10 == 0 {
                format!("{}.00", 500 + i)
            } else {
                format!("{}.{:02}", 10 + i % 15, i % 100)
            };
            s.push_str(&format!("{i},{amt}\n"));
        }
        score_csv(&s)
    };
    let healthy_decimals = {
        let choices = ["12.5", "12.25", "13", "12.125", "11.75"];
        let mut s = String::from("id,weight_kg\n");
        for i in 0..1_000usize {
            s.push_str(&format!("{i},{}\n", choices[i % choices.len()]));
        }
        score_csv(&s)
    };

    let corrupt_err = {
        let mut s = String::from("id,amount\n");
        for i in 0..1_000usize {
            if i % 10 < 3 {
                s.push_str(&format!("{i},ERR\n"));
            } else {
                s.push_str(&format!("{i},{:.1}\n", i as f64 * 1.5));
            }
        }
        score_csv(&s)
    };
    let corrupt_neg_age = {
        let mut s = String::from("id,age\n");
        for i in 0..1_000usize {
            let age = if i % 5 == 0 { -5 } else { 30 };
            s.push_str(&format!("{i},{age}\n"));
        }
        score_csv(&s)
    };
    let corrupt_dups = {
        let mut s = String::from("id,name\n");
        for i in 0..1_000usize {
            let k = i % 500;
            s.push_str(&format!("{k},name{k}\n"));
        }
        score_csv(&s)
    };

    assert_eq!(healthy_ref, 100.0);
    assert_eq!(healthy_hire, 100.0);
    assert_eq!(healthy_heavy, 100.0);
    assert_eq!(healthy_decimals, 100.0);
    assert!(healthy_optional >= 97.0, "optional={healthy_optional}");

    let min_healthy = [
        healthy_ref,
        healthy_hire,
        healthy_optional,
        healthy_heavy,
        healthy_decimals,
    ]
    .into_iter()
    .fold(f64::INFINITY, f64::min);

    for (name, score) in [
        ("corrupt, 30% ERR in amount", corrupt_err),
        ("corrupt, 20% negative age", corrupt_neg_age),
        ("corrupt, every row twice", corrupt_dups),
    ] {
        assert!(
            score < healthy_ref,
            "{name} ({score}) must score below healthy reference ({healthy_ref})"
        );
        assert!(
            score < min_healthy,
            "{name} ({score}) must score below every healthy case (min={min_healthy})"
        );
    }
}

#[test]
fn forty_thousand_row_parity_exercises_all_four_step4_changes() {
    const ROWS: usize = 40_000;
    let mut csv = String::with_capacity(ROWS * 36);
    csv.push_str("hire_date,amount,age,coupon\n");
    let mut jsonl = String::with_capacity(ROWS * 72);
    let mut json_arr = String::with_capacity(ROWS * 74);
    json_arr.push('[');

    let mut hire_col = Vec::with_capacity(ROWS);
    let mut amount_col = Vec::with_capacity(ROWS);
    let mut age_col = Vec::with_capacity(ROWS);
    let mut coupon_col: Vec<Option<String>> = Vec::with_capacity(ROWS);

    for i in 0..ROWS {
        let hire = if i % 2_000 == 1_999 {
            "2019-13-45".to_string()
        } else {
            format!("2019-{:02}-{:02}", 1 + i % 12, 1 + i % 28)
        };
        let amount = if i % 100 == 0 {
            format!("{}.50", 50_000 + i)
        } else {
            format!("{}.{:02}", 10 + i % 50, i % 100)
        };
        let age = if i % 10 == 0 {
            "-5".to_string()
        } else {
            format!("{}", 20 + i % 60)
        };
        let coupon = if i % 10 < 6 {
            None
        } else {
            Some("SAVE10".to_string())
        };

        let coupon_str = coupon.as_deref().unwrap_or("");
        csv.push_str(&format!("{hire},{amount},{age},{coupon_str}\n"));
        let json_coupon = match &coupon {
            Some(v) => format!("\"{v}\""),
            None => "null".to_string(),
        };
        let obj = format!(
            "{{\"hire_date\":\"{hire}\",\"amount\":\"{amount}\",\"age\":\"{age}\",\"coupon\":{json_coupon}}}"
        );
        jsonl.push_str(&obj);
        jsonl.push('\n');
        if i > 0 {
            json_arr.push(',');
        }
        json_arr.push_str(&obj);

        hire_col.push(Some(hire));
        amount_col.push(Some(amount));
        age_col.push(Some(age));
        coupon_col.push(coupon);
    }
    json_arr.push(']');

    let csv_file = write_csv(&csv);
    let mut jsonl_file = tempfile::Builder::new()
        .suffix(".jsonl")
        .tempfile()
        .unwrap();
    jsonl_file.write_all(jsonl.as_bytes()).unwrap();
    jsonl_file.flush().unwrap();
    let mut json_file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
    json_file.write_all(json_arr.as_bytes()).unwrap();
    json_file.flush().unwrap();

    let mut reports: Vec<(&str, ProfileReport)> = vec![
        (
            "csv_auto",
            Profiler::new()
                .engine(EngineType::Auto)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_incremental",
            Profiler::new()
                .engine(EngineType::Incremental)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_columnar",
            Profiler::new()
                .engine(EngineType::Columnar)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "jsonl",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(jsonl_file.path())
                .unwrap(),
        ),
        (
            "json",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(json_file.path())
                .unwrap(),
        ),
    ];

    #[cfg(feature = "parquet")]
    {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("hire_date", DataType::Utf8, true),
            Field::new("amount", DataType::Utf8, true),
            Field::new("age", DataType::Utf8, true),
            Field::new("coupon", DataType::Utf8, true),
        ]));
        let to_arr = |col: &[Option<String>]| -> ArrayRef {
            let arr: StringArray = col.iter().map(|v| v.as_deref()).collect();
            Arc::new(arr)
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                to_arr(&hire_col),
                to_arr(&amount_col),
                to_arr(&age_col),
                to_arr(&coupon_col),
            ],
        )
        .unwrap();
        let pq_file = tempfile::Builder::new()
            .suffix(".parquet")
            .tempfile()
            .unwrap();
        let writer_file = std::fs::File::create(pq_file.path()).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(writer_file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        reports.push((
            "parquet_file",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(pq_file.path())
                .unwrap(),
        ));
        let pq_bytes = std::fs::read(pq_file.path()).unwrap();
        let pq_options =
            dataprof::AnalysisOptions::default().with_reference_date(Some(day(REFERENCE)));
        reports.push((
            "parquet_bytes",
            dataprof::analyze_parquet_bytes_with_options(
                pq_bytes.into(),
                "step4.parquet",
                &dataprof::ParquetConfig::default(),
                &pq_options,
            )
            .unwrap(),
        ));
    }

    let snapshot = |report: &ProfileReport| -> Value {
        let doc = serde_json::to_value(report).unwrap();
        let quality = report.quality.as_ref().unwrap();
        serde_json::json!({
            "confidence": doc["quality"]["confidence"],
            "exact_dimensions": quality.exact_dimensions(),
            "sampled_dimensions": quality.sampled_dimensions(),
            "scores": doc["quality"]["scores"],
            "completeness": doc["quality"]["metrics"]["completeness"],
            "consistency": doc["quality"]["metrics"]["consistency"],
            "uniqueness": doc["quality"]["metrics"]["uniqueness"],
            "accuracy": doc["quality"]["metrics"]["accuracy"],
            "timeliness": doc["quality"]["metrics"]["timeliness"],
            "precision": doc["quality"]["metrics"]["precision"],
        })
    };

    let reference = snapshot(&reports[0].1);
    // Sanity check all 4 step-4 properties on the reference 40k report.
    // The age rule scores accuracy exactly; its outlier fences come from the
    // column sample, so accuracy is listed as sampled while confidence stays
    // exact.
    assert_eq!(reference["confidence"], "Exact");
    assert_eq!(
        reference["sampled_dimensions"],
        serde_json::json!(["accuracy"])
    );
    assert_eq!(reference["scores"]["dimension_scores"]["timeliness"], 100.0);
    assert_eq!(
        reference["scores"]["dimension_scores"]["precision"],
        Value::Null
    );
    assert_eq!(reference["scores"]["dimension_scores"]["accuracy"], 90.0);
    assert_eq!(
        reference["scores"]["dimension_scores"]["completeness"],
        85.0
    );
    assert_eq!(reference["precision"]["decimal_places_consistency"], 100.0);
    assert_eq!(reference["completeness"]["complete_records_ratio"], 40.0);

    for (label, report) in &reports[1..] {
        assert_eq!(
            snapshot(report),
            reference,
            "[{label}] quality scores, provenance, or contributions diverged from csv_auto at 40k rows"
        );
    }
}

#[test]
fn confidence_tracks_scored_dimensions_only() {
    const ROWS: usize = 12_000;
    let mut csv = String::with_capacity(ROWS * 16);
    csv.push_str("id,amount\n");
    for i in 0..ROWS {
        let amount = if i % 100 == 0 {
            format!("{}.50", 50_000 + i)
        } else {
            format!("{}.{:02}", 10 + i % 50, i % 100)
        };
        csv.push_str(&format!("{i},{amount}\n"));
    }
    let file = write_csv(&csv);

    // Only unscored accuracy is sampled (no range/sign rule, numeric columns > 10k):
    // confidence describes the score and stays `Exact`, while provenance lists
    // `accuracy` in `sampled_dimensions` and omits it from `exact_dimensions`.
    let report = Profiler::new()
        .engine(EngineType::Incremental)
        .analyze_file(file.path())
        .unwrap();
    let quality = report.quality.as_ref().unwrap();
    assert!(
        matches!(quality.confidence, MetricConfidence::Exact),
        "expected Exact when only unscored accuracy is sampled, got {:?}",
        quality.confidence
    );
    assert_eq!(
        quality.sampled_dimensions(),
        Some(vec!["accuracy".to_string()])
    );
    let exact = quality.exact_dimensions().unwrap();
    for dim in ["completeness", "consistency", "duplicate_rows", "precision"] {
        assert!(
            exact.contains(&dim.to_string()),
            "missing {dim} in {exact:?}"
        );
    }
    assert!(!exact.contains(&"accuracy".to_string()));
    assert!(quality.score_bounds().is_none());
    assert_eq!(quality.scores().dimension_scores["accuracy"], None);

    // Canonical JSON round-trip preserves `Exact` confidence AND the lists.
    let json = serde_json::to_string(&report).unwrap();
    let doc: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(doc["quality"]["confidence"], "Exact");
    assert_eq!(
        doc["quality"]["sampled_dimensions"],
        serde_json::json!(["accuracy"])
    );
    let restored: ProfileReport = serde_json::from_str(&json).unwrap();
    let r_quality = restored.quality.as_ref().unwrap();
    assert!(matches!(r_quality.confidence, MetricConfidence::Exact));
    assert_eq!(r_quality.sampled_dimensions(), quality.sampled_dimensions());
    assert_eq!(r_quality.exact_dimensions(), quality.exact_dimensions());

    // Once a scored dimension is sampled (`duplicate_rows` past its exact limit),
    // score confidence becomes `Mixed` and keeps both sampled dimensions listed.
    let mixed_report = Profiler::new()
        .engine(EngineType::Incremental)
        .duplicate_rows_exact_limit(100)
        .analyze_file(file.path())
        .unwrap();
    let mixed_quality = mixed_report.quality.as_ref().unwrap();
    assert!(
        matches!(mixed_quality.confidence, MetricConfidence::Mixed { .. }),
        "expected Mixed when scored duplicate_rows is sampled, got {:?}",
        mixed_quality.confidence
    );
    let mixed_sampled = mixed_quality.sampled_dimensions().unwrap();
    assert!(mixed_sampled.contains(&"duplicate_rows".to_string()));
    assert!(mixed_sampled.contains(&"accuracy".to_string()));
    assert!(mixed_quality.score_bounds().is_some());
}

#[test]
fn full_source_gate_stays_decided_when_only_unscored_accuracy_is_sampled() {
    const ROWS: usize = 12_000;
    let mut csv = String::with_capacity(ROWS * 16);
    csv.push_str("id,amount\n");
    for i in 0..ROWS {
        let amount = if i % 100 == 0 {
            String::new()
        } else if i % 200 == 1 {
            format!("{}.50", 50_000 + i)
        } else {
            format!("{}.{:02}", 10 + i % 50, i % 100)
        };
        csv.push_str(&format!("{i},{amount}\n"));
    }
    let file = write_csv(&csv);
    let report = Profiler::new()
        .engine(EngineType::Incremental)
        .analyze_file(file.path())
        .unwrap();
    let quality = report.quality.as_ref().unwrap();
    assert!(matches!(quality.confidence, MetricConfidence::Exact));
    assert_eq!(
        quality.sampled_dimensions(),
        Some(vec!["accuracy".to_string()])
    );

    // Passing thresholds under full_source stay conclusively Passed (not inconclusive).
    let pass_gate = QualityPolicy::new()
        .scope(PolicyScope::FullSource)
        .min_quality_score(90.0)
        .min_dimension_score(QualityDimension::Completeness, 90.0)
        .min_dimension_score(QualityDimension::Consistency, 90.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(pass_gate.verdict, Verdict::Pass, "{pass_gate:?}");
    for check in &pass_gate.checks {
        assert_eq!(check.status, CheckStatus::Passed, "{check:?}");
        assert_eq!(check.evidence, Evidence::Complete, "{check:?}");
        assert!(check.bounds.is_none(), "{check:?}");
    }

    // Failing thresholds under full_source stay conclusively Failed (not inconclusive).
    let fail_gate = QualityPolicy::new()
        .scope(PolicyScope::FullSource)
        .min_quality_score(100.0)
        .min_dimension_score(QualityDimension::Completeness, 100.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(fail_gate.verdict, Verdict::Fail, "{fail_gate:?}");
    for check in &fail_gate.checks {
        assert_eq!(check.status, CheckStatus::Failed, "{check:?}");
        assert_eq!(check.evidence, Evidence::Complete, "{check:?}");
        assert!(check.bounds.is_none(), "{check:?}");
    }
}

#[test]
fn forty_thousand_row_unscored_accuracy_provenance_and_confidence_match_every_route() {
    const ROWS: usize = 40_000;
    let mut csv = String::with_capacity(ROWS * 30);
    csv.push_str("hire_date,amount,coupon\n");
    let mut jsonl = String::with_capacity(ROWS * 64);
    let mut json_arr = String::with_capacity(ROWS * 66);
    json_arr.push('[');

    let mut hire_col = Vec::with_capacity(ROWS);
    let mut amount_col = Vec::with_capacity(ROWS);
    let mut coupon_col: Vec<Option<String>> = Vec::with_capacity(ROWS);

    for i in 0..ROWS {
        let hire = format!("2019-{:02}-{:02}", 1 + i % 12, 1 + i % 28);
        let amount = if i % 100 == 0 {
            format!("{}.50", 50_000 + i)
        } else {
            format!("{}.{:02}", 10 + i % 50, i % 100)
        };
        let coupon = if i % 10 < 6 {
            None
        } else {
            Some("SAVE10".to_string())
        };
        let coupon_str = coupon.as_deref().unwrap_or("");
        csv.push_str(&format!("{hire},{amount},{coupon_str}\n"));
        let json_coupon = match &coupon {
            Some(v) => format!("\"{v}\""),
            None => "null".to_string(),
        };
        let obj = format!(
            "{{\"hire_date\":\"{hire}\",\"amount\":\"{amount}\",\"coupon\":{json_coupon}}}"
        );
        jsonl.push_str(&obj);
        jsonl.push('\n');
        if i > 0 {
            json_arr.push(',');
        }
        json_arr.push_str(&obj);

        hire_col.push(Some(hire));
        amount_col.push(Some(amount));
        coupon_col.push(coupon);
    }
    json_arr.push(']');

    let csv_file = write_csv(&csv);
    let mut jsonl_file = tempfile::Builder::new()
        .suffix(".jsonl")
        .tempfile()
        .unwrap();
    jsonl_file.write_all(jsonl.as_bytes()).unwrap();
    jsonl_file.flush().unwrap();
    let mut json_file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
    json_file.write_all(json_arr.as_bytes()).unwrap();
    json_file.flush().unwrap();

    let mut reports: Vec<(&str, ProfileReport)> = vec![
        (
            "csv_auto",
            Profiler::new()
                .engine(EngineType::Auto)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_incremental",
            Profiler::new()
                .engine(EngineType::Incremental)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_columnar",
            Profiler::new()
                .engine(EngineType::Columnar)
                .reference_date(day(REFERENCE))
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "jsonl",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(jsonl_file.path())
                .unwrap(),
        ),
        (
            "json",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(json_file.path())
                .unwrap(),
        ),
    ];

    #[cfg(feature = "parquet")]
    {
        use arrow::array::{ArrayRef, StringArray};
        use arrow::datatypes::{DataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("hire_date", DataType::Utf8, true),
            Field::new("amount", DataType::Utf8, true),
            Field::new("coupon", DataType::Utf8, true),
        ]));
        let to_arr = |col: &[Option<String>]| -> ArrayRef {
            let arr: StringArray = col.iter().map(|v| v.as_deref()).collect();
            Arc::new(arr)
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![to_arr(&hire_col), to_arr(&amount_col), to_arr(&coupon_col)],
        )
        .unwrap();
        let pq_file = tempfile::Builder::new()
            .suffix(".parquet")
            .tempfile()
            .unwrap();
        let writer_file = std::fs::File::create(pq_file.path()).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(writer_file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        reports.push((
            "parquet_file",
            Profiler::new()
                .reference_date(day(REFERENCE))
                .analyze_file(pq_file.path())
                .unwrap(),
        ));
        let pq_bytes = std::fs::read(pq_file.path()).unwrap();
        let pq_options =
            dataprof::AnalysisOptions::default().with_reference_date(Some(day(REFERENCE)));
        reports.push((
            "parquet_bytes",
            dataprof::analyze_parquet_bytes_with_options(
                pq_bytes.into(),
                "unscored_acc.parquet",
                &dataprof::ParquetConfig::default(),
                &pq_options,
            )
            .unwrap(),
        ));
    }

    let expected = serde_json::json!({
        "confidence": "Exact",
        "exact_dimensions": [
            "completeness",
            "consistency",
            "duplicate_rows",
            "timeliness",
            "validity",
            "precision",
        ],
        "sampled_dimensions": ["accuracy"],
        "score_bounds": Value::Null,
        "accuracy_score": Value::Null,
    });

    for (label, report) in &reports {
        let doc = serde_json::to_value(report).unwrap();
        let quality = report.quality.as_ref().unwrap();
        let got = serde_json::json!({
            "confidence": doc["quality"]["confidence"],
            "exact_dimensions": quality.exact_dimensions(),
            "sampled_dimensions": quality.sampled_dimensions(),
            "score_bounds": doc["quality"].get("score_bounds").cloned().unwrap_or(Value::Null),
            "accuracy_score": doc["quality"]["scores"]["dimension_scores"]["accuracy"],
        });
        assert_eq!(got, expected, "[{label}] provenance/confidence diverged");
    }
}

/// Integers past 2^53 that round to one `f64` are not a constant column: the
/// outlier test reads them exactly, so past the column sample their diagnostic
/// outliers come from a sample and accuracy is listed as sampled, as on any
/// other numeric column past the sample.
#[test]
fn wide_integers_with_equal_f64_extrema_keep_accuracy_sampled() {
    const BASE: u64 = 1 << 60; // f64 spacing here is 256, so BASE..BASE+100 is one f64
    let mut csv = String::from("big\n");
    for i in 0..40_000u64 {
        let offset = if i % 1_000 == 0 { 100 } else { i % 50 };
        csv.push_str(&format!("{}\n", BASE + offset));
    }
    let file = write_csv(&csv);
    let report = Profiler::new().analyze_file(file.path()).unwrap();

    let column = &report.column_profiles[0];
    let dataprof::ColumnStats::Numeric(stats) = &column.stats else {
        panic!("big is not numeric: {:?}", column.stats);
    };
    assert_eq!(stats.min, stats.max, "the fixture needs equal f64 extrema");
    let exact = stats
        .exact
        .as_ref()
        .expect("integer column holds exact extrema");
    assert_ne!(
        exact.min, exact.max,
        "the fixture needs distinct exact extrema"
    );

    let quality = report.quality.as_ref().unwrap();
    assert_eq!(
        quality.sampled_dimensions(),
        Some(vec!["accuracy".to_string()]),
        "exact extrema differ, so the outlier diagnostics are sample-dependent"
    );
    assert!(matches!(quality.confidence, MetricConfidence::Exact));
}

/// A range rule keeps accuracy scored and exact while its unscored outlier
/// fences come from the column sample. The lists record that sampling
/// (accuracy is sampled), but it does not reach the score: confidence stays
/// exact, no score bounds are drawn, and a `full_source` gate on accuracy and
/// on the overall score stays decided.
#[test]
fn exact_accuracy_rules_keep_the_score_exact_while_outlier_diagnostics_are_sampled() {
    const ROWS: usize = 40_000;
    let mut csv = String::with_capacity(ROWS * 16);
    csv.push_str("age,amount\n");
    for i in 0..ROWS {
        let age = 18 + (i * 7) % 70;
        let amount = format!("{}.{:02}", 1 + (i * 13) % 997, i % 100);
        csv.push_str(&format!("{age},{amount}\n"));
    }
    let file = write_csv(&csv);
    let report = Profiler::new().analyze_file(file.path()).unwrap();
    let quality = report.quality.as_ref().unwrap();

    let accuracy = quality.metrics.accuracy.as_ref().unwrap();
    let contributions = accuracy.contributions.as_deref().unwrap();
    assert!(
        contributions.iter().any(|c| c.component == "range_rule"
            && c.scored
            && matches!(c.coverage, dataprof::ContributionCoverage::Complete)),
        "the age rule is scored over every value: {contributions:?}"
    );
    assert!(
        contributions.iter().any(|c| c.component == "outliers"
            && !c.scored
            && !matches!(c.coverage, dataprof::ContributionCoverage::Complete)),
        "the outlier fences come from the sample: {contributions:?}"
    );

    assert_eq!(
        quality.sampled_dimensions(),
        Some(vec!["accuracy".to_string()])
    );
    assert!(
        !quality
            .exact_dimensions()
            .unwrap()
            .contains(&"accuracy".to_string())
    );
    assert_eq!(quality.score_sampled_dimensions(), Some(Vec::new()));
    assert!(matches!(quality.confidence, MetricConfidence::Exact));
    assert!(quality.score_bounds().is_none());
    assert!(
        quality
            .metrics
            .dimension_score(QualityDimension::Accuracy)
            .is_some()
    );

    let gate = QualityPolicy::new()
        .scope(PolicyScope::FullSource)
        .min_quality_score(50.0)
        .min_dimension_score(QualityDimension::Accuracy, 50.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(gate.verdict, Verdict::Pass, "{gate:?}");
    for check in &gate.checks {
        assert_eq!(check.status, CheckStatus::Passed, "{check:?}");
        assert_eq!(check.evidence, Evidence::Complete, "{check:?}");
    }
}
