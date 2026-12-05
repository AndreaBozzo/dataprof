//! A struct child that gained nulls cannot drift against the old definition.
//! Python exercises the Arrow imports in `test_struct_null_baseline.py`.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray, StructArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Fields};
use dataprof::{
    AnalysisOptions, DataFrameLibrary, DataSource, ExecutionMetadata, ProfileReport, Profiler,
    QualityDimension, QualityPolicy, ReportDelta, ReportSide,
};
use dataprof_parquet::{RecordBatchAnalyzer, struct_array_into_parts};
use dataprof_runtime::ReportAssembler;
use serde_json::{Value, json};

const CANONICAL: &str =
    include_str!("../fixtures/release_baselines/struct-0.14.1.canonical.report.json");
const FLAT: &str = include_str!("../fixtures/release_baselines/struct-0.14.1.flat.report.json");
const DEFINITION: &str = "struct_parent_nulls";
const VALUES: [Option<i64>; 2] = [Some(10), Some(0)];

fn profile(values: [Option<i64>; 2], siblings: bool, parent_mask: bool) -> ProfileReport {
    let mut fields = vec![Field::new("v", DataType::Int64, true)];
    let mut children: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(values.to_vec()))];
    if siblings {
        fields.extend([
            Field::new("already_null", DataType::Int64, true),
            Field::new("marker", DataType::Utf8, true),
            Field::new("nan", DataType::Float64, true),
        ]);
        children.extend([
            Arc::new(Int64Array::from(vec![Some(20), None])) as ArrayRef,
            Arc::new(StringArray::from(vec!["value", "null"])) as ArrayRef,
            Arc::new(Float64Array::from(vec![20.0, f64::NAN])) as ArrayRef,
        ]);
    }
    let mask = parent_mask.then(|| NullBuffer::from(vec![true, false]));
    let array = StructArray::new(Fields::from(fields), children, mask);
    let (mut batch, nulls) = struct_array_into_parts(&array).unwrap();
    let options = AnalysisOptions::default();
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    if let Some(nulls) = &nulls {
        batch = analyzer.mask_struct_parent_nulls(&batch, nulls).unwrap();
    }
    analyzer.process_batch(&batch).unwrap();
    let mut report = ReportAssembler::new(
        DataSource::DataFrame {
            name: "test".into(),
            source_library: DataFrameLibrary::PyArrow,
            row_count: batch.num_rows(),
            column_count: batch.num_columns(),
            memory_bytes: None,
            columns_declared: Some(true),
        },
        ExecutionMetadata::new(batch.num_rows(), batch.num_columns(), 0).with_engine("columnar"),
    )
    .columns(analyzer.to_profiles(false, false, None))
    .with_analysis_options(&options)
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_quality_data(analyzer.create_sample_columns())
    .with_lexical_tallies(analyzer.lexical_tallies())
    .with_timeliness_tallies(analyzer.timeliness_tallies())
    .build();
    report.struct_parent_null_columns = analyzer.into_struct_parent_null_columns();
    report
}

fn equal(wrong: &mut Vec<String>, label: &str, got: &Value, want: Value) {
    if *got != want {
        wrong.push(format!("{label}: got {got}, expected {want}"));
    }
}

fn check_drift(
    wrong: &mut Vec<String>,
    label: &str,
    baseline: &ReportSide,
    current: &ProfileReport,
    affected: bool,
    scores_and_fingerprints: bool,
) {
    let mut policy = QualityPolicy::new()
        .max_null_count_increase_any(0)
        .max_null_percentage_increase_any(0.0);
    if scores_and_fingerprints {
        policy = policy
            .max_quality_score_drop(0.0)
            .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
            .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0)
            .max_distinct_drop("v", 0.0)
            .forbid_value_changes(["v"]);
    }
    let result = serde_json::to_value(policy.evaluate_against(current, baseline).unwrap()).unwrap();
    equal(
        wrong,
        &format!("{label}/verdict"),
        &result["verdict"],
        json!(if affected { "inconclusive" } else { "pass" }),
    );
    let common = result["baseline"]["schema"]["common"].as_array().unwrap();
    let checks = result["checks"].as_array().unwrap();
    equal(
        wrong,
        &format!("{label}/check count"),
        &json!(checks.len()),
        json!(2 * common.len() + if scores_and_fingerprints { 5 } else { 0 }),
    );
    if affected {
        equal(
            wrong,
            &format!("{label}/baseline diagnostics"),
            &result["baseline"]["diagnostics"],
            json!([]),
        );
    }
    for check in checks {
        let subject = format!("{label}/{} {}", check["code"], check["column"]);
        let suppressed = affected && check["column"].as_str().is_none_or(|name| name == "v");
        equal(
            wrong,
            &subject,
            &check["status"],
            json!(if suppressed {
                "not_evaluated"
            } else {
                "passed"
            }),
        );
        if suppressed {
            equal(
                wrong,
                &subject,
                &check["reason"],
                json!("definition_not_comparable"),
            );
            equal(wrong, &subject, &check["definition"], json!(DEFINITION));
            equal(wrong, &subject, &check["baseline"]["change"], Value::Null);
        }
    }

    let delta = serde_json::to_value(ReportDelta::between_sides(
        baseline,
        &ReportSide::from_report(current),
    ))
    .unwrap();
    for name in common.iter().filter_map(Value::as_str) {
        let column = &delta["columns"][name];
        let expected = if affected && name == "v" {
            Value::Null
        } else {
            json!(0)
        };
        equal(
            wrong,
            &format!("{label}/{name} count delta"),
            &column["statistics"]["null_count"]["delta"],
            expected.clone(),
        );
        let expected_rate = expected.as_f64().map_or(Value::Null, |v| json!(v));
        equal(
            wrong,
            &format!("{label}/{name} percentage delta"),
            &column["null_pct_delta"],
            expected_rate,
        );
    }
    if scores_and_fingerprints {
        let expected = if affected { Value::Null } else { json!(0.0) };
        equal(
            wrong,
            &format!("{label}/overall delta"),
            &delta["quality_score"]["abs"],
            expected.clone(),
        );
        equal(
            wrong,
            &format!("{label}/completeness delta"),
            &delta["dimensions"]["completeness"]["abs"],
            expected.clone(),
        );
        equal(
            wrong,
            &format!("{label}/uniqueness delta"),
            &delta["dimensions"]["uniqueness"]["abs"],
            expected,
        );
        equal(
            wrong,
            &format!("{label}/fingerprint delta"),
            &delta["columns"]["v"]["fingerprint_changed"],
            if affected { Value::Null } else { json!(false) },
        );
        equal(
            wrong,
            &format!("{label}/distinct count delta"),
            &delta["columns"]["v"]["statistics"]["unique_count"]["delta"],
            if affected { Value::Null } else { json!(0) },
        );
    }
}

#[test]
fn struct_null_drift_respects_baseline_definitions() {
    let mut wrong = Vec::new();
    let current = profile(VALUES, false, true);
    let canonical: ProfileReport = serde_json::from_str(CANONICAL).unwrap();
    for (label, baseline) in [
        ("released canonical", ReportSide::from_report(&canonical)),
        (
            "released flat",
            ReportSide::from_summary_json(FLAT).unwrap(),
        ),
    ] {
        check_drift(&mut wrong, label, &baseline, &current, true, true);
    }

    let current = profile(VALUES, true, true);
    let mut legacy: Value =
        serde_json::from_str(&profile(VALUES, true, false).summary_json().unwrap()).unwrap();
    legacy["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove(DEFINITION);
    let legacy = ReportSide::from_summary_json(&legacy.to_string()).unwrap();
    check_drift(
        &mut wrong,
        "legacy with unaffected siblings",
        &legacy,
        &current,
        true,
        true,
    );
    let stored: ProfileReport =
        serde_json::from_str(&serde_json::to_string(&current).unwrap()).unwrap();
    check_drift(
        &mut wrong,
        "stored canonical as current",
        &legacy,
        &stored,
        true,
        true,
    );
    let flat = ReportSide::from_summary_json(&current.summary_json().unwrap()).unwrap();
    let stored_delta = serde_json::to_value(ReportDelta::between_sides(&legacy, &flat)).unwrap();
    equal(
        &mut wrong,
        "stored flat as current/count delta",
        &stored_delta["columns"]["v"]["statistics"]["null_count"]["delta"],
        Value::Null,
    );
    for (label, baseline) in [
        ("new canonical", ReportSide::from_report(&stored)),
        ("new flat", flat),
    ] {
        check_drift(&mut wrong, label, &baseline, &current, false, true);
    }
    let new_baseline = profile(VALUES, true, false);
    let result = QualityPolicy::new()
        .max_null_count_increase("v", 0)
        .max_null_percentage_increase("v", 0.0)
        .evaluate_against(&current, &ReportSide::from_report(&new_baseline))
        .unwrap();
    equal(
        &mut wrong,
        "new baseline with real drift",
        &serde_json::to_value(result).unwrap()["verdict"],
        json!("fail"),
    );

    let values = [None, Some(0)];
    let mut legacy = profile(values, false, false);
    legacy
        .metric_semantics
        .as_mut()
        .unwrap()
        .struct_parent_nulls = None;
    check_drift(
        &mut wrong,
        "became all null under the new definition",
        &ReportSide::from_report(&legacy),
        &profile(values, false, true),
        true,
        true,
    );

    let corpus = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/release_baselines");
    let canonical: ProfileReport = serde_json::from_str(include_str!(
        "../fixtures/release_baselines/wide_integers.csv.report.json"
    ))
    .unwrap();
    let current = Profiler::new()
        .analyze_file(corpus.join("wide_integers.csv"))
        .unwrap();
    check_drift(
        &mut wrong,
        "released CSV",
        &ReportSide::from_report(&canonical),
        &current,
        false,
        false,
    );

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
