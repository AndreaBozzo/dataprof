//! Per-column numeric value bounds (`min_value`, `max_value`) in the quality
//! gate (#908).
//!
//! `python/tests/test_value_bounds.py` is the Python twin; it also covers the
//! Python in-memory routes, `check()` keywords, CLI flags and policy file.

use std::io::Write;

use dataprof::{
    AnalysisOptions, CheckCode, CheckStatus, ColumnProfile, ColumnStats, CsvParserConfig, DataType,
    EvidenceGap, ExecutionMetadata, Expectation, GateResult, MetricPack, MetricValue, NativeType,
    NotEvaluated, NumericStats, PolicyError, PolicyScope, ProfileReport, Profiler, QualityPolicy,
    StopCondition, Verdict, analyze_csv_file,
};
use dataprof_metrics::analyze_declared_column;
use dataprof_runtime::ReportAssembler;
use serde_json::{Value, json};

fn temp_file(suffix: &str, contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn check_for<'a>(result: &'a GateResult, code: CheckCode, column: &str) -> &'a dataprof::Check {
    result
        .checks
        .iter()
        .find(|c| c.code == code && c.column.as_deref() == Some(column))
        .unwrap_or_else(|| panic!("no {code} check for {column} in {result:?}"))
}

fn round_trip(report: &ProfileReport) -> ProfileReport {
    let json = serde_json::to_string(report).unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn pass_fail_and_inclusive_bounds_including_sentinel_case() {
    // Real incident shape: a daily CO2 feed with -999.99 missing-value sentinels.
    let csv = temp_file(
        ".csv",
        "date,value,amount\n2025-01-17,425.12,10\n2025-01-18,-999.99,20\n2025-01-19,426.05,30\n",
    );
    let report = Profiler::new().analyze_file(csv.path()).unwrap();

    // Sentinel fails min_value=0, while max_value=1000 passes.
    let result = QualityPolicy::new()
        .min_value("value", 0.0)
        .max_value("value", 1000.0)
        .min_value("amount", 10.0)
        .max_value("amount", 30.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Fail);

    let min_val = check_for(&result, CheckCode::MinValue, "value");
    assert_eq!(min_val.status, CheckStatus::Failed);
    assert_eq!(min_val.observed, Some(MetricValue::Value(-999.99)));
    assert!(matches!(
        min_val.expected,
        Expectation::AtLeast {
            value: MetricValue::Value(v),
            ..
        } if v == 0.0
    ));

    let max_val = check_for(&result, CheckCode::MaxValue, "value");
    assert_eq!(max_val.status, CheckStatus::Passed);
    assert_eq!(max_val.observed, Some(MetricValue::Value(426.05)));
    assert!(matches!(
        max_val.expected,
        Expectation::AtMost {
            value: MetricValue::Value(v),
            ..
        } if v == 1000.0
    ));

    // Inclusive endpoints: min == min_value and max == max_value pass.
    assert_eq!(
        check_for(&result, CheckCode::MinValue, "amount").status,
        CheckStatus::Passed
    );
    assert_eq!(
        check_for(&result, CheckCode::MaxValue, "amount").status,
        CheckStatus::Passed
    );

    // Equal min and max on a constant column passes.
    let constant_csv = temp_file(".csv", "k\n42\n42\n");
    let constant_report = Profiler::new().analyze_file(constant_csv.path()).unwrap();
    let constant_res = QualityPolicy::new()
        .min_value("k", 42.0)
        .max_value("k", 42.0)
        .evaluate(&constant_report)
        .unwrap();
    assert_eq!(constant_res.verdict, Verdict::Pass);

    // Max violation alone fails.
    let max_fail = QualityPolicy::new()
        .max_value("amount", 29.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(max_fail.verdict, Verdict::Fail);
    assert_eq!(
        check_for(&max_fail, CheckCode::MaxValue, "amount").status,
        CheckStatus::Failed
    );
    assert_eq!(
        check_for(&max_fail, CheckCode::MaxValue, "amount").observed,
        Some(MetricValue::Value(30.0))
    );
}

#[test]
fn not_evaluated_reasons_for_missing_and_non_numeric_columns() {
    let jsonl = temp_file(
        ".jsonl",
        concat!(
            "{\"text\":\"alpha\",\"dt\":\"2025-01-01\",\"flag\":true,\"empty\":null,\"nested\":{\"a\":1},\"inf_only\":\"inf\"}\n",
            "{\"text\":\"beta\",\"dt\":\"2025-01-02\",\"flag\":false,\"empty\":null,\"nested\":{\"a\":2},\"inf_only\":\"-inf\"}\n"
        ),
    );
    let report = Profiler::new().analyze_file(jsonl.path()).unwrap();

    let result = QualityPolicy::new()
        .min_value("missing_col", 0.0)
        .min_value("text", 0.0)
        .min_value("dt", 0.0)
        .min_value("flag", 0.0)
        .min_value("empty", 0.0)
        .min_value("nested", 0.0)
        .min_value("inf_only", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);

    let missing = check_for(&result, CheckCode::MinValue, "missing_col");
    assert_eq!(
        missing.status,
        CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled)
    );
    assert_eq!(missing.observed, None);

    let mut wrong = Vec::new();
    for col in ["text", "dt", "flag", "empty", "nested", "inf_only"] {
        let check = check_for(&result, CheckCode::MinValue, col);
        if check.status != CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
            || check.observed.is_some()
            || check.message.is_empty()
        {
            wrong.push(format!(
                "{col}: {:?} obs={:?} msg={:?}",
                check.status, check.observed, check.message
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "unexpected non-numeric outcomes:\n{}",
        wrong.join("\n")
    );

    // Statistics pack skipped -> NotAssessed.
    let num_csv = temp_file(".csv", "x\n1\n2\n3\n");
    let no_stats = Profiler::new()
        .metric_packs(vec![MetricPack::Schema])
        .analyze_file(num_csv.path())
        .unwrap();
    let skipped = QualityPolicy::new()
        .min_value("x", 0.0)
        .evaluate(&no_stats)
        .unwrap();
    assert_eq!(skipped.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&skipped, CheckCode::MinValue, "x").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );

    // Synthetic non-finite NumericStats must never pass.
    let mut bad_stats = NumericStats::empty();
    bad_stats.min = f64::NEG_INFINITY;
    bad_stats.max = f64::INFINITY;
    let mut bad_col = ColumnProfile::new("x", DataType::Float, 2, 0);
    bad_col.unique_count = Some(2);
    bad_col.unique_count_is_approximate = Some(false);
    bad_col.invalid_count = Some(0);
    bad_col.stats = ColumnStats::Numeric(bad_stats);
    let bad_stats_report = ReportAssembler::new(
        dataprof::DataSource::File {
            path: "synthetic.csv".to_string(),
            format: dataprof::FileFormat::Csv,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        },
        ExecutionMetadata::new(2, 1, 1),
    )
    .columns(vec![bad_col])
    .build();
    let non_finite = QualityPolicy::new()
        .min_value("x", 0.0)
        .max_value("x", 10.0)
        .evaluate(&bad_stats_report)
        .unwrap();
    assert_eq!(non_finite.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&non_finite, CheckCode::MinValue, "x").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
    assert_eq!(
        check_for(&non_finite, CheckCode::MaxValue, "x").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
}

#[test]
fn partial_scan_fails_on_witnessed_violation_and_is_not_evaluated_when_within() {
    let mut rows = String::from("bad,clean\n");
    rows.push_str("-999.99,10\n");
    for i in 1..200 {
        rows.push_str(&format!("{i},{i}\n"));
    }
    let csv = temp_file(".csv", &rows);

    let truncated = Profiler::new()
        .value_bounds([("bad".to_string(), (Some(0.0), None))].into())
        .stop_when(StopCondition::MaxRows(20))
        .analyze_file(csv.path())
        .unwrap();
    // CSV no longer samples rows. The gate reads only the recorded fact, so a whole
    // read that records sampling stands in for a sampled report.
    let mut sampled = Profiler::new()
        .value_bounds([("bad".to_string(), (Some(0.0), None))].into())
        .analyze_file(csv.path())
        .unwrap();
    sampled.execution.sampling_applied = true;
    sampled.execution.sampling_ratio = Some(0.2);

    for (label, report, expected_gap) in [
        ("truncated", &truncated, EvidenceGap::Truncated),
        ("sampled", &sampled, EvidenceGap::Sampled),
    ] {
        // Witnessed violation fails under BOTH FullSource and Observed.
        for scope in [PolicyScope::FullSource, PolicyScope::Observed] {
            let res = QualityPolicy::new()
                .scope(scope)
                .min_value("bad", 0.0)
                .evaluate(report)
                .unwrap();
            let check = check_for(&res, CheckCode::MinValue, "bad");
            assert_eq!(check.violation_count, Some(1));
            assert!(check.message.contains("partial scan"));
            assert_eq!(
                res.verdict,
                Verdict::Fail,
                "{label} {scope}: witnessed violation must fail"
            );
            assert_eq!(
                check_for(&res, CheckCode::MinValue, "bad").status,
                CheckStatus::Failed,
                "{label} {scope}"
            );
        }

        // Within bound: NotEvaluated(EvidenceIncomplete) under FullSource, Passed under Observed.
        let full = QualityPolicy::new()
            .scope(PolicyScope::FullSource)
            .min_value("clean", 0.0)
            .max_value("clean", 1000.0)
            .evaluate(report)
            .unwrap();
        assert_eq!(full.verdict, Verdict::Inconclusive, "{label} full_source");
        assert!(
            matches!(
                check_for(&full, CheckCode::MinValue, "clean").status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap, .. })
                    if gap == expected_gap
            ),
            "{label} min"
        );
        assert!(
            matches!(
                check_for(&full, CheckCode::MaxValue, "clean").status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap, .. })
                    if gap == expected_gap
            ),
            "{label} max"
        );

        let observed = QualityPolicy::new()
            .scope(PolicyScope::Observed)
            .min_value("clean", 0.0)
            .max_value("clean", 1000.0)
            .evaluate(report)
            .unwrap();
        assert_eq!(observed.verdict, Verdict::Pass, "{label} observed");
    }
}

#[test]
fn float_precision_and_round_trip_agreement() {
    // Float column: -0.00001 rounds via round_4 to 0.0 and passes min_value=0;
    // -0.00006 rounds to -0.0001 and fails min_value=0;
    // 0.12344 rounds to 0.1234 and passes max_value=0.1234;
    // 0.12346 rounds to 0.1235 and fails max_value=0.1234.
    let csv = temp_file(
        ".csv",
        "tiny_neg,small_neg,near_pass,near_fail\n\
         -0.00001,-0.00006,0.12344,0.12346\n\
         1.5,1.5,0.1,0.1\n",
    );
    let live = Profiler::new().analyze_file(csv.path()).unwrap();
    let loaded = round_trip(&live);

    let policy = QualityPolicy::new()
        .min_value("tiny_neg", 0.0)
        .min_value("small_neg", 0.0)
        .max_value("near_pass", 0.1234)
        .max_value("near_fail", 0.1234);

    let live_res = policy.evaluate(&live).unwrap();
    let loaded_res = policy.evaluate(&loaded).unwrap();
    assert_eq!(live_res, loaded_res);

    let tiny = check_for(&live_res, CheckCode::MinValue, "tiny_neg");
    assert_eq!(tiny.status, CheckStatus::Passed);
    assert_eq!(tiny.observed, Some(MetricValue::Value(0.0)));

    let small = check_for(&live_res, CheckCode::MinValue, "small_neg");
    assert_eq!(small.status, CheckStatus::Failed);
    assert_eq!(small.observed, Some(MetricValue::Value(-0.0001)));

    let pass = check_for(&live_res, CheckCode::MaxValue, "near_pass");
    assert_eq!(pass.status, CheckStatus::Passed);
    assert_eq!(pass.observed, Some(MetricValue::Value(0.1234)));

    let fail = check_for(&live_res, CheckCode::MaxValue, "near_fail");
    assert_eq!(fail.status, CheckStatus::Failed);
    assert_eq!(fail.observed, Some(MetricValue::Value(0.1235)));
}

#[test]
fn exact_integer_past_2_to_53_compares_exactly_live_and_loaded() {
    // 2^53 = 9007199254740992; 2^53 + 1 = 9007199254740993 rounds to 2^53 in f64.
    let csv = temp_file(
        ".csv",
        "big_pos,big_neg,at_bound\n\
         9007199254740992,-9007199254740992,9007199254740992\n\
         9007199254740993,-9007199254740993,9007199254740992\n",
    );
    let live = Profiler::new().analyze_file(csv.path()).unwrap();
    let loaded = round_trip(&live);

    let policy = QualityPolicy::new()
        .max_value("big_pos", 9007199254740992.0)
        .min_value("big_neg", -9007199254740992.0)
        .min_value("at_bound", 9007199254740992.0)
        .max_value("at_bound", 9007199254740992.0);

    let live_res = policy.evaluate(&live).unwrap();
    let loaded_res = policy.evaluate(&loaded).unwrap();
    assert_eq!(live_res, loaded_res);

    assert_eq!(
        check_for(&live_res, CheckCode::MaxValue, "big_pos").status,
        CheckStatus::Failed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MinValue, "big_neg").status,
        CheckStatus::Failed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MinValue, "at_bound").status,
        CheckStatus::Passed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MaxValue, "at_bound").status,
        CheckStatus::Passed
    );
}

#[cfg(feature = "parquet")]
#[test]
fn exact_wide_decimal_compares_exactly_live_and_loaded() {
    use std::sync::Arc;

    use arrow::array::Decimal128Array;
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    // 1000000000000000.01 and 999999999999999.99 both round to 1000000000000000.0 in f64.
    // Also check exact non-dyadic decimal boundaries: 0.10 and 99.99.
    let schema = Arc::new(Schema::new(vec![
        Field::new("wide_high", ArrowDataType::Decimal128(20, 2), false),
        Field::new("wide_low", ArrowDataType::Decimal128(20, 2), false),
        Field::new("price", ArrowDataType::Decimal128(12, 2), false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(
                Decimal128Array::from(vec![
                    100_000_000_000_000_000_i128,
                    100_000_000_000_000_001_i128,
                ])
                .with_precision_and_scale(20, 2)
                .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![
                    99_999_999_999_999_999_i128,
                    100_000_000_000_000_000_i128,
                ])
                .with_precision_and_scale(20, 2)
                .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![10_i128, 9999_i128])
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let parquet = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(parquet.reopen().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let live = Profiler::new().analyze_file(parquet.path()).unwrap();
    let loaded = round_trip(&live);

    let policy = QualityPolicy::new()
        .max_value("wide_high", 1_000_000_000_000_000.0)
        .min_value("wide_low", 1_000_000_000_000_000.0)
        .min_value("price", 0.1)
        .max_value("price", 99.99);

    let live_res = policy.evaluate(&live).unwrap();
    let loaded_res = policy.evaluate(&loaded).unwrap();
    assert_eq!(live_res, loaded_res);

    assert_eq!(
        check_for(&live_res, CheckCode::MaxValue, "wide_high").status,
        CheckStatus::Failed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MinValue, "wide_low").status,
        CheckStatus::Failed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MinValue, "price").status,
        CheckStatus::Passed
    );
    assert_eq!(
        check_for(&live_res, CheckCode::MaxValue, "price").status,
        CheckStatus::Passed
    );
}

#[test]
fn argument_errors_reject_non_finite_and_inverted_bounds() {
    let csv = temp_file(".csv", "x\n1\n2\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();

    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(matches!(
            QualityPolicy::new().min_value("x", bad).evaluate(&report),
            Err(PolicyError::ThresholdOutOfRange {
                code: CheckCode::MinValue,
                ..
            })
        ));
        assert!(matches!(
            QualityPolicy::new().max_value("x", bad).evaluate(&report),
            Err(PolicyError::ThresholdOutOfRange {
                code: CheckCode::MaxValue,
                ..
            })
        ));
    }

    assert!(matches!(
        QualityPolicy::new()
            .min_value("x", 10.0)
            .max_value("x", 5.0)
            .evaluate(&report),
        Err(PolicyError::InvalidValueBounds {
            ref column,
            min,
            max,
            ..
        }) if column == "x" && min == 10.0 && max == 5.0
    ));
}

#[test]
fn every_rust_route_delivers_extremes_and_exact_strings() {
    // 12,005 rows exceeds the 10,000-row reservoir cap so extremes at the tail
    // prove every route tracks min/max and exact extremes over all scanned rows.
    let mut csv_body = String::from("int_col,float_col\n");
    let mut json_records = Vec::with_capacity(12_005);
    let mut int_vals = Vec::with_capacity(12_005);
    let mut float_vals = Vec::with_capacity(12_005);
    for i in 0..12_004_i64 {
        let iv = 100 + (i % 50);
        let fv = 10.5 + (i % 5) as f64;
        csv_body.push_str(&format!("{iv},{fv}\n"));
        json_records.push(json!({"int_col": iv, "float_col": fv}));
        int_vals.push(iv);
        float_vals.push(fv);
    }
    // Tail extremes past the reservoir cap, including an integer past 2^53.
    let tail_int = 9_007_199_254_740_993_i64;
    let tail_float = -999.99_f64;
    csv_body.push_str(&format!("{tail_int},{tail_float}\n"));
    json_records.push(json!({"int_col": tail_int, "float_col": tail_float}));
    int_vals.push(tail_int);
    float_vals.push(tail_float);

    let csv = temp_file(".csv", &csv_body);
    let jsonl_body: String = json_records.iter().map(|r| format!("{r}\n")).collect();
    let json_file = temp_file(".json", &Value::from(json_records).to_string());
    let jsonl_file = temp_file(".jsonl", &jsonl_body);

    let mut reports: Vec<(String, ProfileReport)> = vec![(
        "csv standard".into(),
        analyze_csv_file(csv.path(), &CsvParserConfig::default()).unwrap(),
    )];
    {
        reports.push((
            "csv columnar".to_string(),
            Profiler::new().analyze_file(csv.path()).unwrap(),
        ));
    }
    reports.push((
        "json".into(),
        Profiler::new().analyze_file(json_file.path()).unwrap(),
    ));
    reports.push((
        "jsonl".into(),
        Profiler::new().analyze_file(jsonl_file.path()).unwrap(),
    ));

    #[cfg(feature = "parquet")]
    {
        use std::sync::Arc;

        use arrow::array::{Float64Array, Int64Array};
        use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("int_col", ArrowDataType::Int64, false),
            Field::new("float_col", ArrowDataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(int_vals.clone())),
                Arc::new(Float64Array::from(float_vals.clone())),
            ],
        )
        .unwrap();
        let pq = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(pq.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        reports.push((
            "parquet".into(),
            Profiler::new().analyze_file(pq.path()).unwrap(),
        ));
    }

    // Database column analyzer path (PostgreSQL NUMERIC + integer column).
    let int_strings: Vec<String> = int_vals.iter().map(ToString::to_string).collect();
    let float_strings: Vec<String> = float_vals.iter().map(ToString::to_string).collect();
    let opts = AnalysisOptions::default();
    let db_report = ReportAssembler::new(
        dataprof::DataSource::Query {
            engine: dataprof::QueryEngine::Postgres,
            statement: "SELECT int_col, float_col FROM t".into(),
            database: None,
            execution_id: None,
        },
        ExecutionMetadata::new(int_strings.len(), 2, 1),
    )
    .columns(vec![
        analyze_declared_column(
            "int_col",
            &int_strings,
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "INT8")),
        ),
        analyze_declared_column(
            "float_col",
            &float_strings,
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "NUMERIC")),
        ),
    ])
    .build();
    reports.push(("db analyze_declared_column".into(), db_report));

    let policy = QualityPolicy::new()
        .max_value("int_col", 9_007_199_254_740_992.0)
        .min_value("float_col", 0.0);

    let mut wrong = Vec::new();
    for (route, report) in &reports {
        let int_profile = report
            .column_profiles
            .iter()
            .find(|c| c.name == "int_col")
            .unwrap();
        let exact_max = match &int_profile.stats {
            ColumnStats::Numeric(n) => n.exact.as_ref().map(|e| e.max.as_str()),
            _ => None,
        };
        if exact_max != Some("9007199254740993") {
            wrong.push(format!("{route} [int_col]: exact.max = {exact_max:?}"));
        }

        let live = policy.evaluate(report).unwrap();
        let loaded = policy.evaluate(&round_trip(report)).unwrap();
        if live != loaded {
            wrong.push(format!("{route}: live != loaded"));
        }
        for (code, col) in [
            (CheckCode::MaxValue, "int_col"),
            (CheckCode::MinValue, "float_col"),
        ] {
            let check = check_for(&live, code, col);
            if check.status != CheckStatus::Failed {
                wrong.push(format!("{route} [{col} {code}]: got {:?}", check.status));
            }
        }
    }
    assert!(wrong.is_empty(), "route mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn float_bound_verdict_survives_a_reload_where_rounding_is_not_idempotent() {
    // Near 4e11 the fourth-decimal rounding can land on a half: the maximum
    // 400000000000.0003662109375 shows as ...0004, and that shown value
    // rounds again to ...0005. Comparing the once-rounded value passed this
    // bound live and failed it after a reload (PR #1453 review).
    let csv = temp_file(".csv", "x\n1.5\n400000000000.0003662109375\n");
    let live = Profiler::new().analyze_file(csv.path()).unwrap();
    let loaded = round_trip(&live);
    let policy = QualityPolicy::new().max_value("x", 400_000_000_000.0 + 7.0 / 16_384.0);

    let live_check = policy.evaluate(&live).unwrap();
    let loaded_check = policy.evaluate(&loaded).unwrap();
    assert_eq!(live_check, loaded_check);
    assert_eq!(
        check_for(&live_check, CheckCode::MaxValue, "x").status,
        CheckStatus::Failed
    );
}

#[test]
fn a_whole_bound_printed_as_another_integer_is_refused() {
    // 2^60 is exact as an f64 but prints as 1152921504606847000, the number
    // the exact comparison would read: 2^60 + 1 passed max_value(2^60).
    let two_60 = 2f64.powi(60);
    for policy in [
        QualityPolicy::new().max_value("x", two_60),
        QualityPolicy::new().min_value("x", -two_60),
    ] {
        let error = policy.validate().unwrap_err();
        assert!(
            matches!(error, PolicyError::AmbiguousValueBound { .. }),
            "{error:?}"
        );
        // The form shown is the same f64, so it is no bound to ask for.
        let message = error.to_string();
        assert!(
            message.ends_with("give a bound with fewer digits"),
            "{message}"
        );
    }
    for bound in [9007199254740992.0, -9007199254740992.0, 1e18, 0.1, 1e300] {
        assert_eq!(
            QualityPolicy::new().max_value("x", bound).validate(),
            Ok(())
        );
    }
}

#[test]
fn a_failing_extreme_past_2_to_53_names_its_exact_value() {
    // observed is an f64 and shows 9007199254740993 as 9007199254740992, the
    // bound itself; the message carries the exact maximum (PR #1453 review).
    let csv = temp_file(".csv", "id\n1\n9007199254740993\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();
    let result = QualityPolicy::new()
        .max_value("id", 9007199254740992.0)
        .evaluate(&report)
        .unwrap();
    let check = check_for(&result, CheckCode::MaxValue, "id");
    assert_eq!(check.status, CheckStatus::Failed);
    assert!(
        check
            .message
            .ends_with("; the exact maximum is 9007199254740993"),
        "{}",
        check.message
    );

    let exact_in_f64 = QualityPolicy::new()
        .max_value("id", 9007199254740992.0)
        .evaluate(
            &Profiler::new()
                .analyze_file(temp_file(".csv", "id\n1\n2\n").path())
                .unwrap(),
        )
        .unwrap();
    let message = &check_for(&exact_in_f64, CheckCode::MaxValue, "id").message;
    assert!(!message.contains("exact"), "{message}");
}

#[test]
fn counted_extremes_survive_stream_and_report_forms() {
    use dataprof_runtime::flat_summary::FlatSummary;
    let input = b"id,amount\n1,5\n2,-3\n3,-9\n4,7\n";
    let policy = QualityPolicy::new()
        .min_value("amount", 0.0)
        .max_value("amount", 5.0);
    let read = |profiler: Profiler| {
        profiler
            .analyze_reader(
                std::io::Cursor::new(input),
                dataprof::FileFormat::Csv,
                "bounds.csv",
            )
            .unwrap()
    };
    let report = read(Profiler::new().value_bounds_from_policy(&policy));
    let counts = report.column_profiles[1].value_bounds.unwrap();
    assert_eq!((counts.below_min, counts.above_max), (2, 1));
    assert_eq!(
        round_trip(&report).column_profiles[1].value_bounds,
        Some(counts)
    );
    let flat = FlatSummary::from_json(&report.summary_json().unwrap()).unwrap();
    assert_eq!(flat.columns[1].value_bounds, Some(counts));
    let old = read(Profiler::new());
    assert!(
        !serde_json::to_string(&old)
            .unwrap()
            .contains("value_bounds")
    );
    assert!(round_trip(&old).column_profiles[1].value_bounds.is_none());
}

#[test]
fn only_matching_decisions_attach_counts() {
    let csv = temp_file(".csv", "amount\n-3\n-9\n5\n7\n");
    let policy = QualityPolicy::new()
        .min_value("amount", 0.0)
        .max_value("amount", 5.0);
    let report = Profiler::new()
        .value_bounds_from_policy(&policy)
        .analyze_file(csv.path())
        .unwrap();
    let result = policy.evaluate(&report).unwrap();
    let lower = check_for(&result, CheckCode::MinValue, "amount");
    assert_eq!(lower.violation_count, Some(2));
    assert_eq!(lower.observed, Some(MetricValue::Value(-9.0)));
    assert!(lower.message.contains("2 values below"));
    assert_eq!(
        check_for(&result, CheckCode::MaxValue, "amount").violation_count,
        Some(1)
    );
    let other = QualityPolicy::new()
        .min_value("amount", -5.0)
        .max_value("amount", 6.0);
    let plain = Profiler::new().analyze_file(csv.path()).unwrap();
    assert_eq!(
        other.evaluate(&report).unwrap().checks,
        other.evaluate(&plain).unwrap().checks
    );
}

#[test]
fn merged_counts_follow_the_final_extreme_precision() {
    use dataprof_metrics::{ColumnPlan, ColumnState};
    let part = |values: &[&str], min| {
        let mut state = ColumnState::bind(
            ColumnPlan::for_text("x").with_value_bounds(Some((Some(min), Some(1.0)))),
        );
        for value in values {
            state.observe_value(value);
        }
        state
    };
    let mut left = part(&[], 0.0);
    left.try_merge(&part(&["-2", "0", "1", "3"], 0.0)).unwrap();
    left.try_merge(&part(&["-0.00001", "-1", "1.5"], 0.0))
        .unwrap();
    let counts = left.finish_profile().value_bounds.unwrap();
    assert_eq!((counts.below_min, counts.above_max), (2, 2));
    assert!(left.try_merge(&part(&["-2"], -1.0)).is_err());
    left.merge(&part(&["-2"], -1.0));
    assert!(left.finish_profile().value_bounds.is_none());
}

/// Typed cells are counted on their own path, apart from text ones.
#[cfg(feature = "parquet")]
#[test]
fn typed_parquet_columns_count_against_their_bounds() {
    use arrow::array::{ArrayRef, Float64Array, Int64Array};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use std::sync::Arc;

    let whole = Int64Array::from(vec![Some(5), Some(-3), None, Some(-9), Some(7)]);
    let float = Float64Array::from(vec![Some(-0.5), Some(0.0), Some(9.5), None, Some(5.0)]);
    let batch = RecordBatch::try_from_iter([
        ("whole", Arc::new(whole) as ArrayRef),
        ("float", Arc::new(float) as ArrayRef),
    ])
    .unwrap();
    let file = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let policy = QualityPolicy::new()
        .min_value("whole", 0.0)
        .max_value("whole", 5.0)
        .min_value("float", 0.0)
        .max_value("float", 5.0);
    let report = Profiler::new()
        .value_bounds_from_policy(&policy)
        .analyze_file(file.path())
        .unwrap();
    let counts = |name: &str| {
        let column = report.column_profiles.iter().find(|c| c.name == name);
        let bounds = column.unwrap().value_bounds.unwrap();
        (bounds.below_min, bounds.above_max)
    };
    assert_eq!(counts("whole"), (2, 1));
    assert_eq!(counts("float"), (1, 1));
}

/// A nonzero decimal can be too small for a float. The extreme then breaks a
/// zero bound, so the count has to include it.
#[test]
fn a_decimal_that_underflows_still_counts_against_zero() {
    use dataprof_metrics::{ColumnPlan, ColumnState};
    let counts = |bounds, values: &[&str]| {
        let mut state = ColumnState::bind(
            ColumnPlan::for_text("x")
                .with_decimal_values(true)
                .with_declared_type(Some(DataType::Float))
                .with_value_bounds(Some(bounds)),
        );
        for value in values {
            state.observe_value(value);
        }
        let profile = state.finish_profile();
        let ColumnStats::Numeric(stats) = &profile.stats else {
            panic!("numeric statistics expected");
        };
        assert!(stats.exact.is_some());
        let counted = profile.value_bounds.unwrap();
        (counted.below_min, counted.above_max)
    };
    let zeros = (Some(0.0), Some(0.0));
    assert_eq!(counts(zeros, &["-1e-400", "0", "1"]), (1, 1));
    assert_eq!(counts(zeros, &["1e-400", "-1", "0"]), (1, 1));
    assert_eq!(counts(zeros, &["-0.0", "0", "-0"]), (0, 0));
    assert_eq!(counts((Some(-0.0), Some(-0.0)), &["0", "0.0"]), (0, 0));
}

/// Counts taken against one bound say nothing about another.
#[test]
fn merged_collections_drop_counts_of_other_bounds() {
    use dataprof_runtime::StreamingColumnCollection;
    let options = |min: f64, group_min: f64| {
        AnalysisOptions::default()
            .with_group_by(Some("k".into()))
            .with_value_bounds([("x".to_string(), (Some(min), None))].into())
            .with_group_value_bounds([("x".to_string(), (Some(group_min), None))].into())
    };
    let scan = |options: &AnalysisOptions, key: &str| {
        let mut part = StreamingColumnCollection::from_options(options);
        part.process_record(
            &["k".to_string(), "x".to_string()],
            [key.to_string(), "-3".to_string()],
        );
        part
    };
    let own = options(0.0, 0.0);
    for (other, table_kept, group_kept) in [
        (options(0.0, 0.0), true, true),
        (options(-5.0, 0.0), false, true),
        (options(0.0, -5.0), true, false),
    ] {
        // A receiver with bounds and no rows, then one with another group.
        for mut merged in [
            StreamingColumnCollection::from_options(&own),
            scan(&own, "a"),
        ] {
            merged.merge(scan(&other, "b"));
            let finished = merged.finish_with_options(&own).unwrap();
            let kept = |columns: &[ColumnProfile]| {
                let column = columns.iter().find(|c| c.name == "x").unwrap();
                column.value_bounds.is_some()
            };
            assert_eq!(kept(&finished.profiles), table_kept);
            let Some(dataprof::ProfileGroups::Complete { items, .. }) = finished.groups else {
                panic!("groups complete");
            };
            let adopted = items.last().unwrap();
            assert_eq!(adopted.key, [Some("b".to_string())]);
            assert_eq!(kept(&adopted.column_profiles), group_kept);
        }
    }
}
