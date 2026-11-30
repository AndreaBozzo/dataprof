//! Guards for quality step 4 (`scored` flips and column restrictions).
//!
//! Python twin: `python/tests/test_quality_scored_flips.py`.

use std::io::Write;

use chrono::NaiveDate;
use dataprof::{
    AccuracyScoring, CheckCode, NotEvaluated, PrecisionScoring, ProfileReport, Profiler,
    QualityDimension, QualityPolicy, ReportSide, TimelinessStaleness,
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
