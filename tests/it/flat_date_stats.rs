//! Date statistics in the flat summary and `ReportSide::from_summary_json` (#1526).
//!
//! `python/tests/test_flat_date_stats.py` is the Python twin covering
//! `to_dict()`, `from_dict()`, cross-route flat parity, and `python -m dataprof.check`.

use std::io::Write;

use dataprof::{
    CheckCode, CheckStatus, EvidenceGap, MetricPack, MetricValue, NotEvaluated, PolicyScope,
    ProfileReport, Profiler, QualityPolicy, ReportSide, Verdict,
};
use serde_json::{Value, json};

fn committed_schema() -> Value {
    serde_json::from_str(include_str!(
        "../../docs/schema/profile-report.v1.schema.json"
    ))
    .expect("committed profile report schema must be valid JSON")
}

fn validator(schema: &Value) -> jsonschema::Validator {
    jsonschema::draft202012::options()
        .build(schema)
        .expect("committed profile report schema must compile")
}

fn assert_valid(schema: &Value, instance: &Value) {
    let errors: Vec<String> = validator(schema)
        .iter_errors(instance)
        .map(|error| error.to_string())
        .collect();
    assert!(
        errors.is_empty(),
        "document did not validate against committed schema:\n{}",
        errors.join("\n")
    );
}

fn csv_report(contents: &str) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    Profiler::new().analyze_file(file.path()).unwrap()
}

#[test]
fn summary_carries_canonical_date_stats_and_validates_against_schema() {
    let schema = committed_schema();
    let report = csv_report(
        "iso_day,ts,us_slash,amount\n\
         2024-01-01,2024-01-01T08:00:00,01/02/2024,1\n\
         2024-02-01,2024-02-01T23:00:00,12/31/2024,2\n",
    );
    let canonical: Value = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    assert_valid(&schema, &canonical);
    assert_valid(&schema, &summary);

    for name in ["iso_day", "ts", "us_slash"] {
        let canonical_col = canonical["column_profiles"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap();
        let summary_col = summary["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap();
        assert_eq!(
            summary_col["stats"], canonical_col["stats"]["DateTime"],
            "{name}: flat summary date stats must match canonical DateTime stats"
        );
    }

    let iso_stats = &summary["columns"][0]["stats"];
    assert_eq!(iso_stats["min_datetime"], json!("2024-01-01"));
    assert_eq!(iso_stats["max_datetime"], json!("2024-02-01"));
    assert_eq!(iso_stats["duration_days"], json!(31.0));
    assert_eq!(iso_stats["largest_gap"]["days"], json!(31));
    assert!(iso_stats.get("hour_distribution").is_none());
    assert!(iso_stats.get("slash_date_order").is_none());

    let ts_stats = &summary["columns"][1]["stats"];
    assert_eq!(ts_stats["hour_distribution"], json!({"8": 1, "23": 1}));

    let slash_stats = &summary["columns"][2]["stats"];
    assert_eq!(slash_stats["slash_date_order"], json!("month_first"));

    // Without the statistics pack, stats remain absent (not analyzed).
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(b"d\n2024-01-01\n2024-02-01\n").unwrap();
    file.flush().unwrap();
    let no_stats = Profiler::new()
        .metric_packs(vec![MetricPack::Schema])
        .analyze_file(file.path())
        .unwrap();
    let no_stats_summary: Value = serde_json::from_str(&no_stats.summary_json().unwrap()).unwrap();
    assert_valid(&schema, &no_stats_summary);
    assert!(no_stats_summary["columns"][0].get("stats").is_none());
}

#[test]
fn flat_summary_baseline_decides_forbid_date_regression_pass_and_fail() {
    let baseline = csv_report("published_at,x\n2026-06-01,1\n2026-06-10,2\n");
    let baseline_side = ReportSide::from_summary_json(&baseline.summary_json().unwrap()).unwrap();

    for (label, current_max, expected_verdict, expected_delta) in [
        ("equal", "2026-06-10", Verdict::Pass, 0_i64),
        ("later", "2026-06-15", Verdict::Pass, 5_i64),
        ("earlier", "2026-06-05", Verdict::Fail, -5_i64),
    ] {
        let current = csv_report(&format!("published_at,x\n2026-06-01,1\n{current_max},2\n"));
        let result = QualityPolicy::new()
            .forbid_date_regression(["published_at"])
            .scope(PolicyScope::FullSource)
            .evaluate_against(&current, &baseline_side)
            .unwrap();
        assert_eq!(result.verdict, expected_verdict, "{label}");
        let check = result
            .checks
            .iter()
            .find(|c| c.code == CheckCode::ForbidDateRegression)
            .unwrap();
        assert_eq!(
            check.baseline.unwrap().change,
            Some(MetricValue::Days(expected_delta)),
            "{label}"
        );
    }
}

#[test]
fn legacy_flat_summary_without_date_stats_still_loads_and_reports_not_in_baseline() {
    let schema = committed_schema();
    let baseline = csv_report("published_at,x\n2026-06-01,1\n2026-06-10,2\n");
    let mut legacy: Value = serde_json::from_str(&baseline.summary_json().unwrap()).unwrap();
    legacy["columns"][0]
        .as_object_mut()
        .unwrap()
        .remove("stats");
    assert_valid(&schema, &legacy);

    let legacy_side = ReportSide::from_summary_json(&legacy.to_string()).unwrap();
    let current = csv_report("published_at,x\n2026-06-01,1\n2026-06-05,2\n");
    let result = QualityPolicy::new()
        .forbid_date_regression(["published_at"])
        .scope(PolicyScope::FullSource)
        .evaluate_against(&current, &legacy_side)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    let check = result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ForbidDateRegression)
        .unwrap();
    assert_eq!(check.not_evaluated(), Some(&NotEvaluated::NotInBaseline));
}

#[test]
fn malformed_or_null_date_stats_fail_summary_reader_and_schema() {
    let schema = committed_schema();
    let validator = validator(&schema);
    let baseline = csv_report("d\n01/02/2024 08:00:00\n12/31/2024 23:00:00\n");
    let valid: Value = serde_json::from_str(&baseline.summary_json().unwrap()).unwrap();
    assert_valid(&schema, &valid);

    let cases: [(&str, Value, bool); 20] = [
        ("min_datetime", Value::Null, true),
        ("min_datetime", json!(20240101), true),
        ("max_datetime", Value::Null, true),
        ("max_datetime", json!(20241231), true),
        ("duration_days", Value::Null, true),
        ("duration_days", json!("365"), true),
        ("year_distribution", Value::Null, true),
        ("year_distribution", json!({"2024": -1}), true),
        ("year_distribution", json!({"not-a-year": 1}), false),
        ("month_distribution", Value::Null, true),
        ("month_distribution", json!({"1": "two"}), true),
        ("day_of_week_distribution", Value::Null, true),
        ("day_of_week_distribution", json!(["Monday"]), true),
        ("hour_distribution", Value::Null, true),
        ("hour_distribution", json!({"8": -1}), true),
        ("hour_distribution", json!({"-1": 1}), false),
        ("slash_date_order", Value::Null, true),
        ("slash_date_order", json!("year_first"), true),
        ("largest_gap", Value::Null, true),
        (
            "largest_gap",
            json!({"days": "10", "from": "2024-01-01", "to": "2024-01-11"}),
            true,
        ),
    ];

    for (field, bad_value, schema_rejects) in cases {
        let mut malformed = valid.clone();
        malformed["columns"][0]["stats"][field] = bad_value.clone();
        if schema_rejects {
            assert!(
                !validator.is_valid(&malformed),
                "schema should reject {field}={bad_value}"
            );
        }
        let error = ReportSide::from_summary_json(&malformed.to_string()).expect_err(&format!(
            "from_summary_json should reject {field}={bad_value}"
        ));
        assert!(
            error.to_string().contains(field),
            "error for {field}={bad_value} should name the field, got: {error}"
        );
    }

    // A non-YYYY-MM-DD max_datetime string loads as malformed date_stats,
    // matching canonical report behavior.
    let mut bad_date = valid;
    bad_date["columns"][0]["stats"]["max_datetime"] = json!("not-a-date");
    let bad_side = ReportSide::from_summary_json(&bad_date.to_string()).unwrap();
    let current = csv_report("d\n2024-01-02\n2024-12-31\n");
    let result = QualityPolicy::new()
        .forbid_date_regression(["d"])
        .evaluate_against(&current, &bad_side)
        .unwrap();
    let check = result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ForbidDateRegression)
        .unwrap();
    assert_eq!(check.not_evaluated(), Some(&NotEvaluated::NotInBaseline));
    assert!(
        check.message.contains("YYYY-MM-DD"),
        "expected malformed date message, got: {}",
        check.message
    );
}

#[test]
fn flat_summary_preserves_date_statistics_evidence_on_legacy_sampled_baseline() {
    let baseline = csv_report("d\n2026-06-01\n2026-06-10\n");
    let mut summary: Value = serde_json::from_str(&baseline.summary_json().unwrap()).unwrap();
    summary["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("date_statistics");
    summary["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("value_facts");
    summary["columns"][0]["total_count"] = json!(20_000);
    summary["columns"][0]["type_homogeneity"] =
        json!({"numeric": 0, "date": 10_000, "boolean": 0, "text": 0});

    let side = ReportSide::from_summary_json(&summary.to_string()).unwrap();
    let current = csv_report("d\n2026-06-01\n2026-06-15\n");
    let result = QualityPolicy::new()
        .forbid_date_regression(["d"])
        .scope(PolicyScope::FullSource)
        .evaluate_against(&current, &side)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    let check = result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ForbidDateRegression)
        .unwrap();
    assert!(
        matches!(
            check.status,
            CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                gap: EvidenceGap::QualitySampled,
                ..
            })
        ),
        "expected QualitySampled, got {:?}",
        check.status
    );
}
