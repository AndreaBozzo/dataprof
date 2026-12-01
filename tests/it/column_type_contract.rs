//! Declared per-column type contracts (`column_type`) in the quality gate
//! (#1025).
//!
//! `python/tests/test_column_type_contract.py` is the Python twin; it also
//! covers Python in-memory routes (pandas, polars, Arrow table/stream, dict),
//! `check(column_types=...)`, CLI `--column-type`, and policy-file
//! `column_types`.

use std::io::Write;

use dataprof::{
    AnalysisOptions, CheckCode, CheckStatus, CsvParserConfig, DataType, EngineType, EvidenceGap,
    ExecutionMetadata, Expectation, GateResult, MetricValue, NativeType, NotEvaluated, PolicyScope,
    ProfileReport, Profiler, QualityPolicy, SamplingStrategy, StopCondition, Verdict,
    analyze_csv_file,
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

fn check_for<'a>(result: &'a GateResult, column: &str) -> &'a dataprof::Check {
    result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ColumnType && c.column.as_deref() == Some(column))
        .unwrap_or_else(|| panic!("no column_type check for {column} in {result:?}"))
}

fn round_trip(report: &ProfileReport) -> ProfileReport {
    let json = serde_json::to_string(report).unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn pass_fail_all_null_and_not_profiled_across_routes() {
    let csv_body = concat!(
        "id,amount,created_at,active,note,empty_col\n",
        "1,12.5,2025-01-17,true,alpha,\n",
        "2,25.75,2025-01-18,false,beta,\n",
        "3,30.0,2025-01-19,true,gamma,\n",
    );
    let json_records = vec![
        json!({"id": 1, "amount": 12.5, "created_at": "2025-01-17", "active": true, "note": "alpha", "empty_col": null}),
        json!({"id": 2, "amount": 25.75, "created_at": "2025-01-18", "active": false, "note": "beta", "empty_col": null}),
        json!({"id": 3, "amount": 30.0, "created_at": "2025-01-19", "active": true, "note": "gamma", "empty_col": null}),
    ];
    let jsonl_body: String = json_records.iter().map(|r| format!("{r}\n")).collect();

    let csv = temp_file(".csv", csv_body);
    let json_file = temp_file(".json", &Value::from(json_records).to_string());
    let jsonl_file = temp_file(".jsonl", &jsonl_body);

    type RouteCase = (String, ProfileReport, Option<(&'static str, &'static str)>);
    let mut routes: Vec<RouteCase> = vec![
        (
            "csv standard".into(),
            analyze_csv_file(csv.path(), &CsvParserConfig::default()).unwrap(),
            None,
        ),
        (
            "csv auto".into(),
            Profiler::new()
                .engine(EngineType::Auto)
                .analyze_file(csv.path())
                .unwrap(),
            None,
        ),
        (
            "csv incremental".into(),
            Profiler::new()
                .engine(EngineType::Incremental)
                .analyze_file(csv.path())
                .unwrap(),
            None,
        ),
        (
            "csv columnar".into(),
            Profiler::new()
                .engine(EngineType::Columnar)
                .analyze_file(csv.path())
                .unwrap(),
            None,
        ),
        (
            "json".into(),
            Profiler::new().analyze_file(json_file.path()).unwrap(),
            None,
        ),
        (
            "jsonl".into(),
            Profiler::new().analyze_file(jsonl_file.path()).unwrap(),
            None,
        ),
    ];

    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let csv_bytes_report = runtime
            .block_on(Profiler::new().profile_stream(BytesSource::new(
                csv_body.as_bytes().to_vec().into(),
                AsyncSourceInfo::new("inline.csv", FileFormat::Csv),
            )))
            .unwrap();
        routes.push(("csv bytes".into(), csv_bytes_report, None));
    }

    #[cfg(feature = "parquet")]
    {
        use std::sync::Arc;

        use arrow::array::{BooleanArray, Date32Array, Decimal128Array, Int64Array, StringArray};
        use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("amount", ArrowDataType::Decimal128(12, 2), false),
            Field::new("created_at", ArrowDataType::Date32, false),
            Field::new("active", ArrowDataType::Boolean, false),
            Field::new("note", ArrowDataType::Utf8, false),
            Field::new("empty_col", ArrowDataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(
                    Decimal128Array::from(vec![1250_i128, 2575, 3000])
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                ),
                Arc::new(Date32Array::from(vec![20105, 20106, 20107])),
                Arc::new(BooleanArray::from(vec![true, false, true])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
                Arc::new(Int64Array::from(vec![None, None, None])),
            ],
        )
        .unwrap();
        let pq = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(pq.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        routes.push((
            "parquet".into(),
            Profiler::new().analyze_file(pq.path()).unwrap(),
            Some(("amount", "inferred as float from arrow decimal128(12, 2)")),
        ));
    }

    // Database declared-column analyzer route.
    let opts = AnalysisOptions::default();
    let db_report = ReportAssembler::new(
        dataprof::DataSource::Query {
            engine: dataprof::QueryEngine::Postgres,
            statement: "SELECT id, amount, created_at, active, note, empty_col FROM t".into(),
            database: None,
            execution_id: None,
        },
        ExecutionMetadata::new(3, 6, 1),
    )
    .columns(vec![
        analyze_declared_column(
            "id",
            &["1".into(), "2".into(), "3".into()],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "INT4")),
        ),
        analyze_declared_column(
            "amount",
            &["12.50".into(), "25.75".into(), "30.00".into()],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "NUMERIC")),
        ),
        analyze_declared_column(
            "created_at",
            &[
                "2025-01-17".into(),
                "2025-01-18".into(),
                "2025-01-19".into(),
            ],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "DATE")),
        ),
        analyze_declared_column(
            "active",
            &["true".into(), "false".into(), "true".into()],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "BOOL")),
        ),
        analyze_declared_column(
            "note",
            &["alpha".into(), "beta".into(), "gamma".into()],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "TEXT")),
        ),
        analyze_declared_column(
            "empty_col",
            &["".into(), "".into(), "".into()],
            &opts,
            Some(NativeType::new(NativeType::POSTGRESQL, "INT4")),
        ),
    ])
    .build();
    routes.push((
        "db analyze_declared_column".into(),
        db_report,
        Some(("amount", "inferred as float from postgresql NUMERIC")),
    ));

    let pass_policy = QualityPolicy::new()
        .column_type("id", DataType::Integer)
        .column_type("amount", DataType::Float)
        .column_type("created_at", DataType::Date)
        .column_type("active", DataType::Boolean)
        .column_type("note", DataType::String);

    let mixed_policy = QualityPolicy::new()
        .column_type("id", DataType::Integer)
        .column_type("amount", DataType::Integer)
        .column_type("empty_col", DataType::Integer)
        .column_type("absent", DataType::String);

    let mut wrong = Vec::new();
    for (route, report, expected_native_phrase) in &routes {
        let loaded = round_trip(report);

        let pass_live = pass_policy.evaluate(report).unwrap();
        let pass_loaded = pass_policy.evaluate(&loaded).unwrap();
        if pass_live != pass_loaded {
            wrong.push(format!("{route}: pass live != loaded"));
        }
        if pass_live.verdict != Verdict::Pass {
            wrong.push(format!(
                "{route}: pass_policy verdict = {:?}",
                pass_live.verdict
            ));
        }
        if let Some((col, phrase)) = expected_native_phrase {
            let msg = &check_for(&pass_live, col).message;
            if !msg.contains(phrase) {
                wrong.push(format!(
                    "{route} [{col}]: message {msg:?} missing {phrase:?}"
                ));
            }
        }

        let mixed_live = mixed_policy.evaluate(report).unwrap();
        let mixed_loaded = mixed_policy.evaluate(&loaded).unwrap();
        if mixed_live != mixed_loaded {
            wrong.push(format!("{route}: mixed live != loaded"));
        }
        if mixed_live.verdict != Verdict::Fail {
            wrong.push(format!(
                "{route}: mixed_policy verdict = {:?}",
                mixed_live.verdict
            ));
        }

        let checks = [
            (
                "id",
                CheckStatus::Passed,
                Some(MetricValue::Type("integer")),
            ),
            (
                "amount",
                CheckStatus::Failed,
                Some(MetricValue::Type("float")),
            ),
            (
                "empty_col",
                CheckStatus::NotEvaluated(NotEvaluated::NotAssessed),
                None,
            ),
            (
                "absent",
                CheckStatus::NotEvaluated(NotEvaluated::ColumnNotProfiled),
                None,
            ),
        ];
        for (col, want_status, want_observed) in checks {
            let chk = check_for(&mixed_live, col);
            if chk.status != want_status {
                wrong.push(format!(
                    "{route} [{col}]: status {:?} != {:?}",
                    chk.status, want_status
                ));
            }
            if chk.observed != want_observed {
                wrong.push(format!(
                    "{route} [{col}]: observed {:?} != {:?}",
                    chk.observed, want_observed
                ));
            }
        }
        let empty_msg = &check_for(&mixed_live, "empty_col").message;
        if !empty_msg.contains("all-null") {
            wrong.push(format!(
                "{route} [empty_col]: message {empty_msg:?} does not mention all-null"
            ));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn zero_row_column_is_not_assessed() {
    let csv = temp_file(".csv", "id,name\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();
    let result = QualityPolicy::new()
        .column_type("id", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(result.verdict, Verdict::Inconclusive);
    let chk = check_for(&result, "id");
    assert_eq!(
        chk.status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
    assert_eq!(chk.observed, None);
    assert!(
        chk.message.contains("establishes no type"),
        "{}",
        chk.message
    );
}

#[test]
fn identifier_satisfies_string_and_declared_identifier_requires_identifier() {
    let csv_body = "code,label\nA-1,alpha\nA-2,beta\nA-3,gamma\n";
    let csv = temp_file(".csv", csv_body);
    let jsonl = temp_file(
        ".jsonl",
        "{\"code\":\"A-1\",\"label\":\"alpha\"}\n{\"code\":\"A-2\",\"label\":\"beta\"}\n",
    );
    let mut routes: Vec<(String, ProfileReport)> = vec![
        (
            "csv incremental".into(),
            Profiler::new()
                .engine(EngineType::Incremental)
                .identifier_columns(vec!["code".into()])
                .analyze_file(csv.path())
                .unwrap(),
        ),
        (
            "csv columnar".into(),
            Profiler::new()
                .engine(EngineType::Columnar)
                .identifier_columns(vec!["code".into()])
                .analyze_file(csv.path())
                .unwrap(),
        ),
        (
            "jsonl".into(),
            Profiler::new()
                .identifier_columns(vec!["code".into()])
                .analyze_file(jsonl.path())
                .unwrap(),
        ),
    ];

    #[cfg(feature = "parquet")]
    {
        use std::sync::Arc;

        use arrow::array::StringArray;
        use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        let schema = Arc::new(Schema::new(vec![
            Field::new("code", ArrowDataType::Utf8, false),
            Field::new("label", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A-1", "A-2", "A-3"])),
                Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
            ],
        )
        .unwrap();
        let pq = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(pq.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        routes.push((
            "parquet".into(),
            Profiler::new()
                .identifier_columns(vec!["code".into()])
                .analyze_file(pq.path())
                .unwrap(),
        ));
    }

    let mut wrong = Vec::new();
    for (route, report) in &routes {
        // Declared string passes on inferred identifier.
        let as_string = QualityPolicy::new()
            .column_type("code", DataType::String)
            .evaluate(report)
            .unwrap();
        let chk_str = check_for(&as_string, "code");
        if chk_str.status != CheckStatus::Passed
            || chk_str.observed != Some(MetricValue::Type("identifier"))
        {
            wrong.push(format!(
                "{route} [code as string]: status={:?}, observed={:?}",
                chk_str.status, chk_str.observed
            ));
        }

        // Declared identifier passes on inferred identifier, fails on plain string.
        let as_ident = QualityPolicy::new()
            .column_type("code", DataType::Identifier)
            .column_type("label", DataType::Identifier)
            .evaluate(report)
            .unwrap();
        if check_for(&as_ident, "code").status != CheckStatus::Passed {
            wrong.push(format!(
                "{route} [code as identifier]: status={:?}",
                check_for(&as_ident, "code").status
            ));
        }
        if check_for(&as_ident, "label").status != CheckStatus::Failed {
            wrong.push(format!(
                "{route} [label as identifier]: status={:?}",
                check_for(&as_ident, "label").status
            ));
        }

        // Declared integer fails on inferred identifier.
        let as_int = QualityPolicy::new()
            .column_type("code", DataType::Integer)
            .evaluate(report)
            .unwrap();
        if check_for(&as_int, "code").status != CheckStatus::Failed {
            wrong.push(format!(
                "{route} [code as integer]: status={:?}",
                check_for(&as_int, "code").status
            ));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn partial_scan_leaves_text_inferred_unevaluated_under_full_source_and_decides_under_observed() {
    let mut csv_body = String::from("id,note\n");
    for i in 1..=100 {
        csv_body.push_str(&format!("{i},row-{i}\n"));
    }
    let csv = temp_file(".csv", &csv_body);

    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(20))
        .analyze_file(csv.path())
        .unwrap();
    let sampled = Profiler::new()
        .sampling(SamplingStrategy::Systematic { interval: 5 })
        .analyze_file(csv.path())
        .unwrap();

    // JSONL with a malformed line (RecordsSkipped).
    let jsonl = temp_file(
        ".jsonl",
        "{\"id\": 1, \"note\": \"a\"}\nnot json\n{\"id\": 2, \"note\": \"b\"}\n",
    );
    let skipped = Profiler::new().analyze_file(jsonl.path()).unwrap();

    let cases = [
        ("truncated", truncated, EvidenceGap::Truncated),
        ("sampled", sampled, EvidenceGap::Sampled),
        ("records_skipped", skipped, EvidenceGap::RecordsSkipped),
    ];

    let mut wrong = Vec::new();
    for (label, report, expected_gap) in &cases {
        // Both match (id=integer) and mismatch (note=integer) are unevaluated under FullSource.
        let full = QualityPolicy::new()
            .column_type("id", DataType::Integer)
            .column_type("note", DataType::Integer)
            .evaluate(report)
            .unwrap();
        if full.verdict != Verdict::Inconclusive {
            wrong.push(format!("{label} full_source: verdict = {:?}", full.verdict));
        }
        for (col, want_obs) in [("id", "integer"), ("note", "string")] {
            let chk = check_for(&full, col);
            if !matches!(
                chk.status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { gap, .. })
                if gap == *expected_gap
            ) {
                wrong.push(format!(
                    "{label} full_source [{col}]: status {:?} != EvidenceIncomplete({expected_gap:?})",
                    chk.status
                ));
            }
            if chk.observed != Some(MetricValue::Type(want_obs)) {
                wrong.push(format!(
                    "{label} full_source [{col}]: observed {:?}",
                    chk.observed
                ));
            }
        }

        // Under Observed, both decide on what was read.
        let observed = QualityPolicy::new()
            .scope(PolicyScope::Observed)
            .column_type("id", DataType::Integer)
            .column_type("note", DataType::Integer)
            .evaluate(report)
            .unwrap();
        if observed.verdict != Verdict::Fail {
            wrong.push(format!(
                "{label} observed: verdict = {:?}",
                observed.verdict
            ));
        }
        if check_for(&observed, "id").status != CheckStatus::Passed {
            wrong.push(format!(
                "{label} observed [id]: {:?}",
                check_for(&observed, "id").status
            ));
        }
        if check_for(&observed, "note").status != CheckStatus::Failed {
            wrong.push(format!(
                "{label} observed [note]: {:?}",
                check_for(&observed, "note").status
            ));
        }
    }

    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[cfg(feature = "parquet")]
#[test]
fn partial_scan_decides_declared_non_text_parquet_columns_under_full_source() {
    use std::sync::Arc;

    use arrow::array::{
        Array, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, Int64Array, ListArray,
        StringArray, TimestampMicrosecondArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType as ArrowDataType, Field, Int32Type, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let n = 50usize;
    let ids: Vec<i64> = (1..=n as i64).collect();
    let decimals: Vec<i128> = (1..=n as i128).map(|i| i * 100).collect();
    let timestamps: Vec<i64> = (0..n as i64)
        .map(|i| 1_700_000_000_000_000 + i * 86_400_000_000)
        .collect();
    let flags: Vec<bool> = (0..n).map(|i| i % 2 == 0).collect();
    let bins: Vec<&[u8]> = vec![b"\x01\x02"; n];
    let text_digits: Vec<String> = (1..=n).map(|i| i.to_string()).collect();
    let text_refs: Vec<&str> = text_digits.iter().map(String::as_str).collect();
    let all_null_int: Vec<Option<i64>> = vec![None; n];

    let list_values = Arc::new(Int64Array::from((0..n as i64).collect::<Vec<_>>()));
    let list_offsets = OffsetBuffer::from_lengths(vec![1; n]);
    let list_field = Arc::new(Field::new("item", ArrowDataType::Int64, false));
    let list_arr = ListArray::new(list_field.clone(), list_offsets, list_values, None);

    let dict_str: DictionaryArray<Int32Type> = text_refs.iter().copied().collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", ArrowDataType::Int64, false),
        Field::new("amount", ArrowDataType::Decimal128(12, 2), false),
        Field::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("flag", ArrowDataType::Boolean, false),
        Field::new("raw", ArrowDataType::Binary, false),
        Field::new("items", ArrowDataType::List(list_field), false),
        Field::new("text_digits", ArrowDataType::Utf8, false),
        Field::new("dict_text", dict_str.data_type().clone(), false),
        Field::new("all_null_id", ArrowDataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(
                Decimal128Array::from(decimals)
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
            Arc::new(TimestampMicrosecondArray::from(timestamps).with_timezone("UTC")),
            Arc::new(BooleanArray::from(flags)),
            Arc::new(BinaryArray::from(bins)),
            Arc::new(list_arr),
            Arc::new(StringArray::from(text_refs)),
            Arc::new(dict_str),
            Arc::new(Int64Array::from(all_null_int)),
        ],
    )
    .unwrap();

    let pq = tempfile::NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(pq.reopen().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let report = Profiler::new()
        .stop_when(StopCondition::MaxRows(10))
        .analyze_file(pq.path())
        .unwrap();

    // Declared non-text columns settle under FullSource, both pass and fail.
    let settled = QualityPolicy::new()
        .column_type("id", DataType::Integer)
        .column_type("amount", DataType::Float)
        .column_type("ts", DataType::Date)
        .column_type("flag", DataType::Boolean)
        .column_type("raw", DataType::String)
        .column_type("items", DataType::Nested)
        .evaluate(&report)
        .unwrap();
    assert_eq!(settled.verdict, Verdict::Pass, "{settled:?}");

    let settled_fail = QualityPolicy::new()
        .column_type("id", DataType::String)
        .column_type("amount", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(settled_fail.verdict, Verdict::Fail);
    assert_eq!(check_for(&settled_fail, "id").status, CheckStatus::Failed);
    assert_eq!(
        check_for(&settled_fail, "amount").status,
        CheckStatus::Failed
    );

    let dict_native = report
        .column_profiles
        .iter()
        .find(|profile| profile.name == "dict_text")
        .and_then(|profile| profile.native_type.as_ref())
        .map(|native| native.name.clone());
    assert!(
        dict_native
            .as_deref()
            .is_some_and(|name| name.starts_with("dictionary<values=string")),
        "dict_text must be read as an Arrow dictionary of strings: {dict_native:?}"
    );
    // Arrow text and dictionary-of-text columns are re-inferred, so FullSource leaves them unevaluated.
    let text_full = QualityPolicy::new()
        .column_type("text_digits", DataType::Integer)
        .column_type("dict_text", DataType::Integer)
        .column_type("all_null_id", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(text_full.verdict, Verdict::Inconclusive);
    for col in ["text_digits", "dict_text"] {
        assert!(
            matches!(
                check_for(&text_full, col).status,
                CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete {
                    gap: EvidenceGap::Truncated,
                    ..
                })
            ),
            "{col}: {:?}",
            check_for(&text_full, col).status
        );
    }
    // All-null declared column still establishes no type -> NotAssessed.
    assert_eq!(
        check_for(&text_full, "all_null_id").status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );

    // Observed scope decides the text-inferred Parquet columns.
    let text_obs = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .column_type("text_digits", DataType::Integer)
        .column_type("dict_text", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(text_obs.verdict, Verdict::Pass);
}

#[test]
fn document_shape_and_deterministic_check_order() {
    let csv = temp_file(".csv", "z_col,a_col\n1,hello\n2,world\n");
    let report = Profiler::new().analyze_file(csv.path()).unwrap();

    let forward = QualityPolicy::new()
        .column_type("z_col", DataType::Integer)
        .column_type("a_col", DataType::String)
        .evaluate(&report)
        .unwrap();
    let reverse = QualityPolicy::new()
        .column_type("a_col", DataType::String)
        .column_type("z_col", DataType::Integer)
        .evaluate(&report)
        .unwrap();
    assert_eq!(forward, reverse);
    assert_eq!(
        forward
            .checks
            .iter()
            .map(|c| c.column.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("a_col"), Some("z_col")]
    );

    let doc = serde_json::to_value(&forward).unwrap();
    let z = &doc["checks"][1];
    assert_eq!(z["code"], "column_type");
    assert_eq!(z["column"], "z_col");
    assert_eq!(
        z["expected"],
        json!({"comparison": "is_type", "value": "integer"})
    );
    assert_eq!(z["observed"], "integer");
    assert_eq!(z["status"], "passed");

    let z_check = check_for(&forward, "z_col");
    assert!(matches!(
        z_check.expected,
        Expectation::IsType {
            value: MetricValue::Type("integer"),
            ..
        }
    ));
    assert_eq!(z_check.observed, Some(MetricValue::Type("integer")));
}
