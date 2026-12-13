//! Per-column invalid-value bounds (`max_invalid_percentage`), value-bound
//! handling over excluded invalid values, and `column_type` invalid-value
//! diagnostics in the quality gate (#1514).
//!
//! `python/tests/test_invalid_percentage_gate.py` is the Python twin; it also
//! covers `_profile_routes` (pandas, polars, Arrow, Parquet, bytes, JSON/JSONL,
//! CSV engines), `check()`, flat summaries, and `python -m dataprof.check`.

use std::io::Write;

use dataprof::{
    CheckCode, CheckStatus, ColumnProfile, ColumnStats, CsvParserConfig, DataType, EngineType,
    EvidenceGap, ExecutionMetadata, Expectation, GateResult, MetricPack, MetricValue, NotEvaluated,
    NumericStats, PolicyError, PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide,
    SamplingStrategy, StopCondition, Verdict, analyze_csv_file,
};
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

/// 2,000-row fixture: 1,940 integers + 60 `x` placeholders (3.0% invalid).
fn election_values(with_invalid: bool) -> Vec<String> {
    let mut values: Vec<String> = (1..=1940).map(|i| i.to_string()).collect();
    if with_invalid {
        values.extend(std::iter::repeat_n("x".to_string(), 60));
    }
    values
}

/// 10-row fixture: nine `27.977` values and one `47.385.107` dot-thousands value.
fn dot_thousands_values(with_invalid: bool) -> Vec<String> {
    let mut values: Vec<String> = std::iter::repeat_n("27.977".to_string(), 9).collect();
    if with_invalid {
        values.push("47.385.107".to_string());
    }
    values
}

fn csv_single_column(header: &str, values: &[String]) -> String {
    let mut out = String::with_capacity(header.len() + 1 + values.len() * 12);
    out.push_str(header);
    out.push('\n');
    for v in values {
        out.push_str(v);
        out.push('\n');
    }
    out
}

fn routes_for_string_column(header: &str, values: &[String]) -> Vec<(String, ProfileReport)> {
    let csv_body = csv_single_column(header, values);
    let json_records: Vec<Value> = values.iter().map(|v| json!({ header: v })).collect();
    let jsonl_body: String = json_records.iter().map(|r| format!("{r}\n")).collect();

    let csv = temp_file(".csv", &csv_body);
    let json_file = temp_file(".json", &Value::from(json_records).to_string());
    let jsonl_file = temp_file(".jsonl", &jsonl_body);

    let mut routes = vec![
        (
            "csv standard".to_string(),
            analyze_csv_file(csv.path(), &CsvParserConfig::default()).unwrap(),
        ),
        (
            "csv auto".to_string(),
            Profiler::new()
                .engine(EngineType::Auto)
                .analyze_file(csv.path())
                .unwrap(),
        ),
        (
            "csv incremental".to_string(),
            Profiler::new()
                .engine(EngineType::Incremental)
                .analyze_file(csv.path())
                .unwrap(),
        ),
        (
            "json".to_string(),
            Profiler::new().analyze_file(json_file.path()).unwrap(),
        ),
        (
            "jsonl".to_string(),
            Profiler::new().analyze_file(jsonl_file.path()).unwrap(),
        ),
    ];

    #[cfg(feature = "arrow")]
    routes.push((
        "csv columnar".to_string(),
        Profiler::new()
            .engine(EngineType::Columnar)
            .analyze_file(csv.path())
            .unwrap(),
    ));

    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let bytes_report = runtime
            .block_on(Profiler::new().profile_stream(BytesSource::new(
                csv_body.as_bytes().to_vec().into(),
                AsyncSourceInfo::new("inline.csv", FileFormat::Csv),
            )))
            .unwrap();
        routes.push(("csv bytes".to_string(), bytes_report));
    }

    #[cfg(feature = "parquet")]
    {
        use std::sync::Arc;

        use arrow::array::StringArray;
        use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![Field::new(
            header,
            ArrowDataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(
                values.iter().map(String::as_str).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let pq = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(pq.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        routes.push((
            "parquet string".to_string(),
            Profiler::new().analyze_file(pq.path()).unwrap(),
        ));
    }

    routes
}

#[test]
fn invalid_percentage_and_column_type_across_routes_on_2000_row_fixture() {
    let dirty_routes = routes_for_string_column("votes", &election_values(true));
    let clean_routes = routes_for_string_column("votes", &election_values(false));

    let strict_policy = QualityPolicy::new().max_invalid_percentage("votes", 0.0);
    let below_policy = QualityPolicy::new().max_invalid_percentage("votes", 2.99);
    let exact_policy = QualityPolicy::new().max_invalid_percentage("votes", 3.0);
    let int_type_policy = QualityPolicy::new().column_type("votes", DataType::Integer);

    let mut wrong = Vec::new();
    for (route, report) in &dirty_routes {
        let loaded = round_trip(report);

        let strict_live = strict_policy.evaluate(report).unwrap();
        let strict_loaded = strict_policy.evaluate(&loaded).unwrap();
        if strict_live != strict_loaded {
            wrong.push(format!("{route}: strict live != loaded"));
        }
        if strict_live.verdict != Verdict::Fail {
            wrong.push(format!(
                "{route}: strict verdict = {:?}, want Fail",
                strict_live.verdict
            ));
        }
        let chk = check_for(&strict_live, CheckCode::MaxInvalidPercentage, "votes");
        if chk.status != CheckStatus::Failed
            || chk.observed != Some(MetricValue::Percentage(3.0))
            || !matches!(
                chk.expected,
                Expectation::AtMost {
                    value: MetricValue::Percentage(v),
                    ..
                } if v == 0.0
            )
        {
            wrong.push(format!("{route}: strict check = {chk:?}"));
        }

        if below_policy.evaluate(report).unwrap().verdict != Verdict::Fail {
            wrong.push(format!("{route}: 2.99 threshold should fail on 3.0%"));
        }
        if exact_policy.evaluate(report).unwrap().verdict != Verdict::Pass {
            wrong.push(format!("{route}: 3.0 threshold should pass on 3.0%"));
        }

        let type_live = int_type_policy.evaluate(report).unwrap();
        let type_loaded = int_type_policy.evaluate(&loaded).unwrap();
        if type_live != type_loaded {
            wrong.push(format!("{route}: column_type live != loaded"));
        }
        let type_chk = check_for(&type_live, CheckCode::ColumnType, "votes");
        if type_chk.status != CheckStatus::Failed
            || !type_chk
                .message
                .contains("60 non-null values did not parse as numbers")
        {
            wrong.push(format!(
                "{route}: column_type failed check = {:?} msg={:?}",
                type_chk.status, type_chk.message
            ));
        }
    }

    for (route, report) in &clean_routes {
        let loaded = round_trip(report);
        let strict_live = strict_policy.evaluate(report).unwrap();
        let strict_loaded = strict_policy.evaluate(&loaded).unwrap();
        if strict_live != strict_loaded {
            wrong.push(format!("{route} (clean): live != loaded"));
        }
        if strict_live.verdict != Verdict::Pass {
            wrong.push(format!(
                "{route} (clean): verdict = {:?}, want Pass",
                strict_live.verdict
            ));
        }
        let chk = check_for(&strict_live, CheckCode::MaxInvalidPercentage, "votes");
        if chk.observed != Some(MetricValue::Percentage(0.0)) {
            wrong.push(format!("{route} (clean): observed = {:?}", chk.observed));
        }
        if int_type_policy.evaluate(report).unwrap().verdict != Verdict::Pass {
            wrong.push(format!("{route} (clean): column_type integer should pass"));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn value_bounds_do_not_pass_over_excluded_invalid_values_across_routes() {
    let dirty_routes = routes_for_string_column("Total", &dot_thousands_values(true));
    let clean_routes = routes_for_string_column("Total", &dot_thousands_values(false));

    let max_ok_policy = QualityPolicy::new().max_value("Total", 1_000_000.0);
    let min_ok_policy = QualityPolicy::new().min_value("Total", 0.0);
    let max_ok_observed = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .max_value("Total", 1_000_000.0);
    let max_fail_policy = QualityPolicy::new().max_value("Total", 10.0);
    let min_fail_policy = QualityPolicy::new().min_value("Total", 100.0);

    let mut wrong = Vec::new();
    for (route, report) in &dirty_routes {
        let loaded = round_trip(report);

        for (label, policy, code) in [
            ("max full_source", &max_ok_policy, CheckCode::MaxValue),
            ("min full_source", &min_ok_policy, CheckCode::MinValue),
            ("max observed", &max_ok_observed, CheckCode::MaxValue),
        ] {
            let live = policy.evaluate(report).unwrap();
            let from_json = policy.evaluate(&loaded).unwrap();
            if live != from_json {
                wrong.push(format!("{route} [{label}]: live != loaded"));
            }
            if live.verdict != Verdict::Inconclusive {
                wrong.push(format!(
                    "{route} [{label}]: verdict = {:?}, want Inconclusive",
                    live.verdict
                ));
            }
            let chk = check_for(&live, code, "Total");
            if chk.status != CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
                || chk.observed != Some(MetricValue::Value(27.977))
                || !chk
                    .message
                    .contains("1 non-null value did not parse as a number and was excluded")
            {
                wrong.push(format!(
                    "{route} [{label}]: status={:?} obs={:?} msg={:?}",
                    chk.status, chk.observed, chk.message
                ));
            }
        }

        // A failing bound on parsed values still fails: excluded values cannot make it pass.
        for (label, policy, code) in [
            ("max fail", &max_fail_policy, CheckCode::MaxValue),
            ("min fail", &min_fail_policy, CheckCode::MinValue),
        ] {
            let res = policy.evaluate(report).unwrap();
            if res.verdict != Verdict::Fail
                || check_for(&res, code, "Total").status != CheckStatus::Failed
            {
                wrong.push(format!("{route} [{label}]: expected Fail, got {res:?}"));
            }
        }
    }

    for (route, report) in &clean_routes {
        if max_ok_policy.evaluate(report).unwrap().verdict != Verdict::Pass {
            wrong.push(format!("{route} (clean): max_value should pass"));
        }
        if min_ok_policy.evaluate(report).unwrap().verdict != Verdict::Pass {
            wrong.push(format!("{route} (clean): min_value should pass"));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn none_invalid_count_is_inconclusive_never_pass_and_some_zero_passes() {
    let jsonl = temp_file(
        ".jsonl",
        concat!(
            "{\"num\":10,\"dt\":\"2025-01-01\",\"text\":\"alpha\",\"flag\":true,\"empty\":null,\"nested\":{\"a\":1}}\n",
            "{\"num\":20,\"dt\":\"2025-01-02\",\"text\":\"beta\",\"flag\":false,\"empty\":null,\"nested\":{\"a\":2}}\n",
        ),
    );
    let report = Profiler::new().analyze_file(jsonl.path()).unwrap();

    // Some(0) passes on numeric and date columns.
    let clean = QualityPolicy::new()
        .max_invalid_percentage("num", 0.0)
        .max_invalid_percentage("dt", 0.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(clean.verdict, Verdict::Pass);

    // None (string, boolean, all-null, nested) gives NotAssessed, never pass.
    let none_res = QualityPolicy::new()
        .max_invalid_percentage("text", 100.0)
        .max_invalid_percentage("flag", 100.0)
        .max_invalid_percentage("empty", 100.0)
        .max_invalid_percentage("nested", 100.0)
        .max_invalid_percentage("missing", 100.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(none_res.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&none_res, CheckCode::MaxInvalidPercentage, "missing").status,
        CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled)
    );
    for col in ["text", "flag", "empty", "nested"] {
        let chk = check_for(&none_res, CheckCode::MaxInvalidPercentage, col);
        assert_eq!(
            chk.status,
            CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
            "{col}"
        );
        assert_eq!(chk.observed, None, "{col}");
    }

    // Statistics skipped -> invalid_count is None -> NotAssessed, never pass.
    let num_csv = temp_file(".csv", "votes\n1\n2\n3\n");
    let no_stats = Profiler::new()
        .metric_packs(vec![MetricPack::Schema])
        .analyze_file(num_csv.path())
        .unwrap();
    assert_eq!(no_stats.column_profiles[0].invalid_count, None);
    let skipped = QualityPolicy::new()
        .max_invalid_percentage("votes", 100.0)
        .evaluate(&no_stats)
        .unwrap();
    assert_eq!(skipped.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&skipped, CheckCode::MaxInvalidPercentage, "votes").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );

    // Synthetic report with NumericStats and invalid_count: None (legacy pre-#437 shape)
    // must not pass value bounds, but still fails a witnessed violation.
    let legacy_numeric = ReportAssembler::new(
        dataprof::DataSource::File {
            path: "legacy.csv".to_string(),
            format: dataprof::FileFormat::Csv,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        },
        ExecutionMetadata::new(2, 1, 1),
    )
    .columns(vec![ColumnProfile {
        name: "x".to_string(),
        data_type: DataType::Float,
        null_count: 0,
        total_count: 2,
        fingerprint: None,
        unique_count: Some(2),
        unique_count_is_approximate: Some(false),
        unique_count_lower_bound: None,
        invalid_count: None,
        type_homogeneity: None,
        locale_number_count: None,
        zero_padded_count: None,
        pattern_values_checked: None,
        native_type: None,
        stats: ColumnStats::Numeric(NumericStats {
            min: 1.0,
            max: 10.0,
            ..NumericStats::empty()
        }),
        patterns: None,
    }])
    .build();
    let legacy_within = QualityPolicy::new()
        .min_value("x", 0.0)
        .max_value("x", 100.0)
        .evaluate(&legacy_numeric)
        .unwrap();
    assert_eq!(legacy_within.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&legacy_within, CheckCode::MaxValue, "x").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
    let legacy_fail = QualityPolicy::new()
        .max_value("x", 5.0)
        .evaluate(&legacy_numeric)
        .unwrap();
    assert_eq!(legacy_fail.verdict, Verdict::Fail);

    // Zero non-null rows with Some(0) invalid_count gives NotAssessed (0/0 undefined).
    let zero_non_null = ReportAssembler::new(
        dataprof::DataSource::File {
            path: "all_null.parquet".to_string(),
            format: dataprof::FileFormat::Parquet,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        },
        ExecutionMetadata::new(3, 1, 1),
    )
    .columns(vec![ColumnProfile {
        name: "x".to_string(),
        data_type: DataType::Integer,
        null_count: 3,
        total_count: 3,
        fingerprint: None,
        unique_count: Some(0),
        unique_count_is_approximate: Some(false),
        unique_count_lower_bound: None,
        invalid_count: Some(0),
        type_homogeneity: None,
        locale_number_count: None,
        zero_padded_count: None,
        pattern_values_checked: None,
        native_type: None,
        stats: ColumnStats::None,
        patterns: None,
    }])
    .build();
    let all_null_res = QualityPolicy::new()
        .max_invalid_percentage("x", 0.0)
        .evaluate(&zero_non_null)
        .unwrap();
    assert_eq!(all_null_res.verdict, Verdict::Inconclusive);
    assert_eq!(
        check_for(&all_null_res, CheckCode::MaxInvalidPercentage, "x").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
}

#[test]
fn partial_scan_respects_scope_and_validation_rejects_bad_thresholds() {
    let mut rows = String::from("votes\n");
    for i in 1..=194 {
        rows.push_str(&format!("{i}\n"));
    }
    for _ in 0..6 {
        rows.push_str("x\n");
    }
    let csv = temp_file(".csv", &rows);

    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(csv.path())
        .unwrap();
    let sampled = Profiler::new()
        .sampling(SamplingStrategy::Systematic { interval: 5 })
        .analyze_file(csv.path())
        .unwrap();

    for (label, report, expected_gap) in [
        ("truncated", &truncated, EvidenceGap::Truncated),
        ("sampled", &sampled, EvidenceGap::Sampled),
    ] {
        let full = QualityPolicy::new()
            .scope(PolicyScope::FullSource)
            .max_invalid_percentage("votes", 0.0)
            .evaluate(report)
            .unwrap();
        assert_eq!(full.verdict, Verdict::Inconclusive, "{label}");
        assert!(
            matches!(
                check_for(&full, CheckCode::MaxInvalidPercentage, "votes").status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap, .. })
                    if gap == expected_gap
            ),
            "{label}"
        );

        let observed = QualityPolicy::new()
            .scope(PolicyScope::Observed)
            .max_invalid_percentage("votes", 100.0)
            .evaluate(report)
            .unwrap();
        assert_eq!(observed.verdict, Verdict::Pass, "{label} observed");
    }

    // Threshold validation.
    for bad in [-0.1, 100.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let err = QualityPolicy::new()
            .max_invalid_percentage("votes", bad)
            .validate()
            .unwrap_err();
        assert!(
            matches!(
                err,
                PolicyError::ThresholdOutOfRange {
                    code: CheckCode::MaxInvalidPercentage,
                    ..
                }
            ),
            "bad={bad}: {err:?}"
        );
    }

    // Flat summary carries invalid_count and evaluates as a baseline without error.
    let dirty = Profiler::new().analyze_file(csv.path()).unwrap();
    let summary_json = dirty.summary_json().unwrap();
    let summary_doc: Value = serde_json::from_str(&summary_json).unwrap();
    assert_eq!(summary_doc["columns"][0]["invalid_count"], json!(6));
    let baseline = ReportSide::from_summary_json(&summary_json).unwrap();
    let against = QualityPolicy::new()
        .max_invalid_percentage("votes", 0.0)
        .max_row_count_drop(5.0)
        .evaluate_against(&dirty, &baseline)
        .unwrap();
    assert_eq!(against.verdict, Verdict::Fail);
    assert_eq!(
        check_for(&against, CheckCode::MaxInvalidPercentage, "votes").status,
        CheckStatus::Failed
    );
}

/// `max_invalid_count` decides on the exact count: one `x` in 30,001 values
/// rounds to 0.00% and passes a zero `max_invalid_percentage`, and fails a
/// zero `max_invalid_count` on every route.
#[test]
fn invalid_count_decides_on_the_exact_count_across_routes() {
    let mut dirty: Vec<String> = (1..=30_000).map(|i| i.to_string()).collect();
    dirty.push("x".to_string());
    let clean: Vec<String> = (1..=30_000).map(|i| i.to_string()).collect();

    let policy = QualityPolicy::new()
        .max_invalid_percentage("votes", 0.0)
        .max_invalid_count("votes", 0);
    let mut wrong = Vec::new();
    for (route, report) in routes_for_string_column("votes", &dirty) {
        for (form, report) in [
            ("canonical", report.clone()),
            ("round trip", round_trip(&report)),
        ] {
            let result = policy.evaluate(&report).unwrap();
            let percentage = check_for(&result, CheckCode::MaxInvalidPercentage, "votes");
            let count = check_for(&result, CheckCode::MaxInvalidCount, "votes");
            if percentage.status != CheckStatus::Passed
                || count.status != CheckStatus::Failed
                || count.observed != Some(MetricValue::Count(1))
                || !matches!(
                    count.expected,
                    Expectation::AtMost {
                        value: MetricValue::Count(0),
                        ..
                    }
                )
            {
                wrong.push(format!(
                    "dirty {route} {form}: percentage {:?}, count {:?} observed {:?}",
                    percentage.status, count.status, count.observed
                ));
            }
        }
    }
    for (route, report) in routes_for_string_column("votes", &clean) {
        let result = policy.evaluate(&report).unwrap();
        let count = check_for(&result, CheckCode::MaxInvalidCount, "votes");
        if count.status != CheckStatus::Passed {
            wrong.push(format!("clean {route}: count {:?}", count.status));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn invalid_count_without_a_count_is_inconclusive_and_a_partial_scan_waits() {
    // Statistics skipped, and a text column: no count, never a pass.
    let csv = temp_file(".csv", "votes,label\n1,a\n2,b\n3,c\n");
    let no_stats = Profiler::new()
        .metric_packs(vec![MetricPack::Schema])
        .analyze_file(csv.path())
        .unwrap();
    let with_stats = Profiler::new().analyze_file(csv.path()).unwrap();
    for (label, report, column) in [
        ("statistics skipped", &no_stats, "votes"),
        ("text column", &with_stats, "label"),
    ] {
        let result = QualityPolicy::new()
            .max_invalid_count(column, 100)
            .evaluate(report)
            .unwrap();
        assert_eq!(result.verdict, Verdict::Inconclusive, "{label}");
        let check = check_for(&result, CheckCode::MaxInvalidCount, column);
        assert_eq!(
            check.status,
            CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
            "{label}"
        );
        assert_eq!(check.observed, None, "{label}");
    }

    // Placeholders first: a truncated scan sees them, but the unread rows can
    // retype the column, so a full-source rule waits for the whole source.
    let mut early = String::from("votes\n");
    for _ in 0..6 {
        early.push_str("x\n");
    }
    for i in 1..=194 {
        early.push_str(&format!("{i}\n"));
    }
    let early = temp_file(".csv", &early);
    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(early.path())
        .unwrap();
    for max in [0, 10] {
        let full = QualityPolicy::new()
            .scope(PolicyScope::FullSource)
            .max_invalid_count("votes", max)
            .evaluate(&truncated)
            .unwrap();
        assert!(
            matches!(
                check_for(&full, CheckCode::MaxInvalidCount, "votes").status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::Truncated,
                    ..
                })
            ),
            "max={max}: {full:?}"
        );
    }
    // Observed decides on what was read.
    for (max, status) in [(0, CheckStatus::Failed), (10, CheckStatus::Passed)] {
        let observed = QualityPolicy::new()
            .scope(PolicyScope::Observed)
            .max_invalid_count("votes", max)
            .evaluate(&truncated)
            .unwrap();
        assert_eq!(
            check_for(&observed, CheckCode::MaxInvalidCount, "votes").status,
            status,
            "max={max}"
        );
    }
}

/// The percentage divides by non-null values: nine numbers, one `x` and ten
/// `N/A` null markers is 10%, not 5%.
#[test]
fn invalid_percentage_divides_by_non_null_values() {
    let mut values: Vec<String> = (1..=9).map(|i| i.to_string()).collect();
    values.push("x".to_string());
    values.extend(std::iter::repeat_n("N/A".to_string(), 10));
    let mut wrong = Vec::new();
    for (route, report) in routes_for_string_column("votes", &values) {
        let result = QualityPolicy::new()
            .max_invalid_percentage("votes", 7.5)
            .evaluate(&report)
            .unwrap();
        let check = check_for(&result, CheckCode::MaxInvalidPercentage, "votes");
        if check.status != CheckStatus::Failed
            || check.observed != Some(MetricValue::Percentage(10.0))
        {
            wrong.push(format!("{route}: {:?} {:?}", check.status, check.observed));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A loaded report whose `invalid_count` exceeds the non-null values is
/// inconsistent: neither rule decides on it.
#[test]
fn invalid_count_above_the_non_null_values_is_not_assessed() {
    let csv = temp_file(".csv", "votes\n1\n2\nx\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();
    let mut doc: Value = serde_json::to_value(&report).unwrap();
    let column = doc["column_profiles"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|c| c["name"] == "votes")
        .unwrap();
    column["invalid_count"] = json!(4);
    let loaded: ProfileReport = serde_json::from_value(doc).unwrap();
    let result = QualityPolicy::new()
        .max_invalid_percentage("votes", 100.0)
        .max_invalid_count("votes", 10)
        .evaluate(&loaded)
        .unwrap();
    for code in [CheckCode::MaxInvalidPercentage, CheckCode::MaxInvalidCount] {
        let check = check_for(&result, code, "votes");
        assert_eq!(
            check.status,
            CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
            "{code}"
        );
        assert_eq!(check.observed, None, "{code}");
    }
}
