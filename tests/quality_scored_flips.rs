//! Guards for quality step 4 (`scored` flips and column restrictions).
//!
//! Python twin: `python/tests/test_quality_scored_flips.py`.

use std::io::Write;

use chrono::NaiveDate;
use dataprof::{
    CheckCode, NotEvaluated, ProfileReport, Profiler, QualityDimension, QualityPolicy, ReportSide,
    TimelinessStaleness,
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
