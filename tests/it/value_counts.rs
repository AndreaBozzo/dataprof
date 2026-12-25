//! Exact value counts for named columns and the `allowed_values` /
//! `forbid_new_values` quality gate rules (#1067).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Cursor, Write as _};

use dataprof::{
    AnalysisOptions, CheckCode, CheckStatus, ColumnValueCounts, DEFAULT_VALUE_COUNTS_LIMIT,
    FileFormat, MAX_VALUE_COUNTS_LIMIT, MetricPack, NotEvaluated, NullValues, PolicyDocument,
    PolicyScope, ProfileReport, Profiler, QualityPolicy, ReportSide, SlashDateOrder, StopCondition,
    ValueCountItem, Verdict, analyze_column_with_analysis_options, analyze_csv_file_with_options,
    analyze_csv_from_reader_with_options,
};
use dataprof_core::ingested::IngestedCell;
use dataprof_metrics::{ColumnPlan, ColumnState};
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::Value;
use tempfile::NamedTempFile;

fn temp_file(suffix: &str, contents: impl AsRef<[u8]>) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(contents.as_ref()).unwrap();
    file.flush().unwrap();
    file
}

fn col_vc<'a>(report: &'a ProfileReport, column: &str) -> Option<&'a ColumnValueCounts> {
    report
        .column_profiles
        .iter()
        .find(|c| c.name == column)
        .and_then(|c| c.value_counts.as_ref())
}

fn serialized_vc(report: &ProfileReport, column: &str) -> Value {
    let doc = serde_json::to_value(report).unwrap();
    doc["column_profiles"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == column)
        .unwrap()
        .get("value_counts")
        .cloned()
        .unwrap_or(Value::Null)
}

#[test]
fn default_report_omits_value_counts_and_analysis_settings_key() {
    let csv = "status,amount\nactive,10\nclosed,20\n";
    let file = temp_file(".csv", csv);
    let report = Profiler::new().analyze_file(file.path()).unwrap();
    let doc = serde_json::to_value(&report).unwrap();
    for col in doc["column_profiles"].as_array().unwrap() {
        assert!(
            col.get("value_counts").is_none(),
            "default column profile must omit value_counts"
        );
    }
    assert!(
        doc["analysis_settings"].get("value_counts").is_none(),
        "default analysis_settings must omit value_counts"
    );
    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    for col in summary["columns"].as_array().unwrap() {
        assert!(col.get("value_counts").is_none());
    }
}

#[test]
fn supplier_case_from_issue_1067() {
    let mut baseline_csv = String::from("supplier,amount\n");
    let suppliers = ["SUP_A", "SUP_B", "SUP_C", "SUP_D", "SUP_E", "SUP_F"];
    for (i, sup) in suppliers.iter().cycle().take(120).enumerate() {
        writeln!(&mut baseline_csv, "{sup},{}", i + 1).unwrap();
    }

    let mut defect_csv = baseline_csv.clone();
    for i in 0..836 {
        writeln!(&mut defect_csv, "ND,{}", 1000 + i).unwrap();
    }

    let mut healthy_csv = baseline_csv.clone();
    for (i, sup) in suppliers.iter().cycle().take(60).enumerate() {
        writeln!(&mut healthy_csv, "{sup},{}", 500 + i).unwrap();
    }

    let profiler = || Profiler::new().value_counts_columns(["supplier"]);
    let baseline = profiler()
        .analyze_bytes(baseline_csv.into_bytes(), FileFormat::Csv, "day1.csv")
        .unwrap();
    let defect = profiler()
        .analyze_bytes(defect_csv.into_bytes(), FileFormat::Csv, "day2.csv")
        .unwrap();
    let healthy = profiler()
        .analyze_bytes(healthy_csv.into_bytes(), FileFormat::Csv, "day3.csv")
        .unwrap();

    let allowed_policy = QualityPolicy::new().allowed_values("supplier", suppliers);
    let new_values_policy = QualityPolicy::new().forbid_new_values(["supplier"]);
    let base_side = ReportSide::from_report(&baseline);

    let defect_allowed = allowed_policy.evaluate(&defect).unwrap();
    assert_eq!(defect_allowed.verdict, Verdict::Fail);
    let check = &defect_allowed.checks[0];
    assert_eq!(check.code, CheckCode::AllowedValues);
    assert_eq!(check.status, CheckStatus::Failed);
    assert!(check.message.contains("ND"), "{}", check.message);
    assert!(check.message.contains("836"), "{}", check.message);
    let evidence = check.unexpected_values.as_ref().unwrap();
    assert_eq!(evidence.samples, vec![ValueCountItem::new("ND", 836)]);
    assert_eq!(evidence.distinct_unexpected, Some(1));
    assert_eq!(evidence.unexpected_rows, Some(836));

    let defect_new = new_values_policy
        .evaluate_against(&defect, &base_side)
        .unwrap();
    assert_eq!(defect_new.verdict, Verdict::Fail);
    let check = &defect_new.checks[0];
    assert_eq!(check.code, CheckCode::ForbidNewValues);
    assert_eq!(check.status, CheckStatus::Failed);
    assert!(check.message.contains("ND"), "{}", check.message);
    assert!(check.message.contains("836"), "{}", check.message);
    let evidence = check.unexpected_values.as_ref().unwrap();
    assert_eq!(evidence.samples, vec![ValueCountItem::new("ND", 836)]);

    assert_eq!(
        allowed_policy.evaluate(&healthy).unwrap().verdict,
        Verdict::Pass
    );
    assert_eq!(
        new_values_policy
            .evaluate_against(&healthy, &base_side)
            .unwrap()
            .verdict,
        Verdict::Pass
    );
}

#[test]
fn route_parity_produces_identical_serialized_value_counts() {
    let csv = concat!(
        "status,flag,num,code,when\n",
        "active,true,1,01,2024-01-02\n",
        "active,TRUE,1.0,01,2024-01-02\n",
        "closed,False,1e0,1,2024-01-03\n",
        " EMEA,false,2, EMEA,2024-01-03\n",
        "EMEA ,true,2.0,EMEA ,2024-01-03\n",
        "emea,True,,emea,\n",
        "NA,NULL,N/A,,\n",
    );
    let json_rows = [
        r#"{"status":"active","flag":true,"num":1,"code":"01","when":"2024-01-02"}"#,
        r#"{"status":"active","flag":true,"num":1.0,"code":"01","when":"2024-01-02"}"#,
        r#"{"status":"closed","flag":false,"num":1,"code":"1","when":"2024-01-03"}"#,
        r#"{"status":" EMEA","flag":false,"num":2,"code":" EMEA","when":"2024-01-03"}"#,
        r#"{"status":"EMEA ","flag":true,"num":2.0,"code":"EMEA ","when":"2024-01-03"}"#,
        r#"{"status":"emea","flag":true,"num":null,"code":"emea","when":null}"#,
        r#"{"status":null,"flag":null,"num":null,"code":null,"when":null}"#,
    ];
    let json_text = format!("[{}]", json_rows.join(","));
    let jsonl_text = json_rows.join("\n");

    let csv_file = temp_file(".csv", csv);
    let json_file = temp_file(".json", &json_text);
    let jsonl_file = temp_file(".jsonl", &jsonl_text);

    let cols = ["status", "flag", "num", "code", "when"];
    let limits: BTreeMap<String, usize> = cols
        .iter()
        .map(|&c| (c.to_owned(), DEFAULT_VALUE_COUNTS_LIMIT))
        .collect();
    let options = AnalysisOptions::default().with_value_counts(limits.clone());
    let profiler = || Profiler::new().value_counts(limits.clone());

    let mut routes: Vec<(String, ProfileReport)> = vec![
        (
            "CSV file".into(),
            profiler().analyze_file(csv_file.path()).unwrap(),
        ),
        (
            "CSV bytes".into(),
            profiler()
                .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "in.csv")
                .unwrap(),
        ),
        (
            "CSV reader".into(),
            profiler()
                .analyze_reader(Cursor::new(csv.as_bytes()), FileFormat::Csv, "stream.csv")
                .unwrap(),
        ),
        (
            "CSV standard file".into(),
            analyze_csv_file_with_options(csv_file.path(), &Default::default(), &options).unwrap(),
        ),
        (
            "JSON file".into(),
            profiler().analyze_file(json_file.path()).unwrap(),
        ),
        (
            "JSON bytes".into(),
            profiler()
                .analyze_bytes(json_text.as_bytes().to_vec(), FileFormat::Json, "in.json")
                .unwrap(),
        ),
        (
            "JSONL file".into(),
            profiler().analyze_file(jsonl_file.path()).unwrap(),
        ),
        (
            "JSONL reader".into(),
            profiler()
                .analyze_reader(
                    Cursor::new(jsonl_text.as_bytes()),
                    FileFormat::Jsonl,
                    "stream.jsonl",
                )
                .unwrap(),
        ),
    ];

    // In-memory rows route (`analyze_rows`)
    let row_cols: Vec<Vec<Option<&str>>> = vec![
        vec![
            Some("active"),
            Some("active"),
            Some("closed"),
            Some(" EMEA"),
            Some("EMEA "),
            Some("emea"),
            None,
        ],
        vec![
            Some("true"),
            Some("TRUE"),
            Some("False"),
            Some("false"),
            Some("true"),
            Some("True"),
            None,
        ],
        vec![
            Some("1"),
            Some("1.0"),
            Some("1e0"),
            Some("2"),
            Some("2.0"),
            None,
            None,
        ],
        vec![
            Some("01"),
            Some("01"),
            Some("1"),
            Some(" EMEA"),
            Some("EMEA "),
            Some("emea"),
            None,
        ],
        vec![
            Some("2024-01-02"),
            Some("2024-01-02"),
            Some("2024-01-03"),
            Some("2024-01-03"),
            Some("2024-01-03"),
            None,
            None,
        ],
    ];
    let rows_report = profiler()
        .analyze_rows(
            cols.iter().map(|&c| c.to_owned()).collect(),
            row_cols,
            7,
            |col, row| match col[row] {
                Some(v) => IngestedCell::present_text(v),
                None => IngestedCell::null(),
            },
            |_, _| dataprof::DataSource::Bytes {
                name: "rows".into(),
                format: FileFormat::Csv,
                size_bytes: 0,
                csv_metadata: None,
            },
        )
        .unwrap();
    routes.push(("analyze_rows".into(), rows_report));

    #[cfg(feature = "parquet")]
    {
        use std::sync::Arc;

        use arrow::array::{
            ArrayRef, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, StringArray,
        };
        use arrow::datatypes::{DataType as ArrowType, Field, Int32Type, Schema};
        use arrow::record_batch::RecordBatch;
        use parquet::arrow::ArrowWriter;

        // Status as Dictionary(Int32, Utf8), flag as Boolean, num as Decimal128(6, 2),
        // code as Utf8, when as Date32.
        let status_dict: DictionaryArray<Int32Type> = [
            Some("active"),
            Some("active"),
            Some("closed"),
            Some(" EMEA"),
            Some("EMEA "),
            Some("emea"),
            None,
        ]
        .into_iter()
        .collect();
        let flag = BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            None,
        ]);
        let num = Decimal128Array::from(vec![
            Some(100),
            Some(100),
            Some(100),
            Some(200),
            Some(200),
            None,
            None,
        ])
        .with_precision_and_scale(6, 2)
        .unwrap();
        let code = StringArray::from(vec![
            Some("01"),
            Some("01"),
            Some("1"),
            Some(" EMEA"),
            Some("EMEA "),
            Some("emea"),
            None,
        ]);
        // 2024-01-02 = 19724 days since epoch; 2024-01-03 = 19725
        let when = Date32Array::from(vec![
            Some(19_724),
            Some(19_724),
            Some(19_725),
            Some(19_725),
            Some(19_725),
            None,
            None,
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "status",
                ArrowType::Dictionary(Box::new(ArrowType::Int32), Box::new(ArrowType::Utf8)),
                true,
            ),
            Field::new("flag", ArrowType::Boolean, true),
            Field::new("num", ArrowType::Decimal128(6, 2), true),
            Field::new("code", ArrowType::Utf8, true),
            Field::new("when", ArrowType::Date32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(status_dict) as ArrayRef,
                Arc::new(flag) as ArrayRef,
                Arc::new(num) as ArrayRef,
                Arc::new(code) as ArrayRef,
                Arc::new(when) as ArrayRef,
            ],
        )
        .unwrap();

        let pq_file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(pq_file.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let pq_bytes = std::fs::read(pq_file.path()).unwrap();

        routes.push((
            "Parquet file".into(),
            profiler().analyze_file(pq_file.path()).unwrap(),
        ));
        routes.push((
            "Parquet bytes".into(),
            profiler()
                .analyze_bytes(pq_bytes, FileFormat::Parquet, "in.parquet")
                .unwrap(),
        ));
        routes.push((
            "Arrow batches".into(),
            profiler()
                .analyze_batches(
                    batch.schema(),
                    std::iter::once(Ok::<_, dataprof::DataProfilerError>(batch)),
                    "arrow",
                )
                .unwrap(),
        ));
    }

    let expected_by_col: BTreeMap<&str, Value> = cols
        .iter()
        .map(|&col| (col, serialized_vc(&routes[0].1, col)))
        .collect();

    // Verify canonical counts on the reference route.
    assert_eq!(
        expected_by_col["num"],
        serde_json::json!({
            "state": "complete",
            "limit": 64,
            "values": [
                {"value": "1", "count": 3},
                {"value": "2", "count": 2}
            ]
        })
    );
    assert_eq!(
        expected_by_col["flag"],
        serde_json::json!({
            "state": "complete",
            "limit": 64,
            "values": [
                {"value": "true", "count": 4},
                {"value": "false", "count": 2}
            ]
        })
    );
    assert_eq!(
        expected_by_col["code"],
        serde_json::json!({
            "state": "complete",
            "limit": 64,
            "values": [
                {"value": "01", "count": 2},
                {"value": " EMEA", "count": 1},
                {"value": "1", "count": 1},
                {"value": "EMEA ", "count": 1},
                {"value": "emea", "count": 1}
            ]
        })
    );
    assert_eq!(
        expected_by_col["when"],
        serde_json::json!({
            "state": "complete",
            "limit": 64,
            "values": [
                {"value": "2024-01-03", "count": 3},
                {"value": "2024-01-02", "count": 2}
            ]
        })
    );
    // Documented consequence: `num` has 5 distinct raw spellings in CSV
    // (`1`, `1.0`, `1e0`, `2`, `2.0`) but only 2 canonical value counts.
    let num_col = routes[0]
        .1
        .column_profiles
        .iter()
        .find(|c| c.name == "num")
        .unwrap();
    assert!(
        num_col.unique_count.unwrap() > 2,
        "unique_count counts raw spellings"
    );

    let mut wrong = Vec::new();
    for (route, report) in &routes {
        for &col in &cols {
            let got = serialized_vc(report, col);
            if got != expected_by_col[col] {
                wrong.push(format!(
                    "({route}, {col}): got {got}, expected {}",
                    expected_by_col[col]
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "route mismatches:\n{}", wrong.join("\n"));

    // Standalone CSV reader route (`analyze_csv_from_reader_with_options`)
    let (reader_profiles, _, _, _) = analyze_csv_from_reader_with_options(
        Cursor::new(csv.as_bytes()),
        &Default::default(),
        &options,
    )
    .unwrap();
    for &col in &cols {
        let got = serde_json::to_value(
            &reader_profiles
                .iter()
                .find(|c| c.name == col)
                .unwrap()
                .value_counts,
        )
        .unwrap();
        assert_eq!(got, expected_by_col[col], "CSV standard reader ({col})");
    }

    // Standalone materialized path (`analyze_column_with_analysis_options`)
    let raw_num: Vec<String> = ["1", "1.0", "1e0", "2", "2.0", "", "N/A"]
        .into_iter()
        .map(String::from)
        .collect();
    let materialized = analyze_column_with_analysis_options("num", &raw_num, &options);
    assert_eq!(
        serde_json::to_value(&materialized.value_counts).unwrap(),
        expected_by_col["num"]
    );
}

#[test]
fn values_empty_strings_custom_nulls_all_null_empty_source_and_missing_column() {
    // Empty string under default vs custom null_values
    let csv = "v\n\"\"\nNA\nND\nx\n";
    let default_rep = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "a.csv")
        .unwrap();
    assert_eq!(
        col_vc(&default_rep, "v"),
        Some(&ColumnValueCounts::complete(
            64,
            vec![ValueCountItem::new("ND", 1), ValueCountItem::new("x", 1)],
            None
        ))
    );

    let custom_nulls = Profiler::new()
        .null_values(NullValues::replace(["ND"]))
        .value_counts_columns(["v"])
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "b.csv")
        .unwrap();
    assert_eq!(
        col_vc(&custom_nulls, "v"),
        Some(&ColumnValueCounts::complete(
            64,
            vec![
                ValueCountItem::new("", 1),
                ValueCountItem::new("NA", 1),
                ValueCountItem::new("x", 1),
            ],
            None
        ))
    );

    // All-null column
    let all_null = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\n\nNA\nNULL\n".to_vec(), FileFormat::Csv, "nulls.csv")
        .unwrap();
    assert_eq!(
        col_vc(&all_null, "v"),
        Some(&ColumnValueCounts::complete(64, vec![], None))
    );

    // Empty source (header only, 0 rows)
    let empty = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\n".to_vec(), FileFormat::Csv, "empty.csv")
        .unwrap();
    assert_eq!(
        col_vc(&empty, "v"),
        Some(&ColumnValueCounts::complete(64, vec![], None))
    );

    // Nonexistent column refused
    let err = Profiler::new()
        .value_counts_columns(["missing"])
        .analyze_bytes(b"v\n1\n".to_vec(), FileFormat::Csv, "ok.csv")
        .unwrap_err();
    assert!(
        err.to_string().contains("missing"),
        "expected missing column error, got: {err}"
    );

    // Column excluded by projection refused
    let err = Profiler::new()
        .columns(vec!["a".into()])
        .value_counts_columns(["b"])
        .analyze_bytes(b"a,b\n1,2\n".to_vec(), FileFormat::Csv, "proj.csv")
        .unwrap_err();
    assert!(
        err.to_string().contains("excluded"),
        "expected excluded column error, got: {err}"
    );
}

#[test]
fn caps_boundaries_validation_and_merge_drops_values() {
    // Cap 0 and cap > 1,024 refused
    for bad in [0, MAX_VALUE_COUNTS_LIMIT + 1] {
        let err = Profiler::new()
            .value_counts(BTreeMap::from([("v".into(), bad)]))
            .analyze_bytes(b"v\na\n".to_vec(), FileFormat::Csv, "cap.csv")
            .unwrap_err();
        assert!(
            err.to_string().contains("1024"),
            "cap {bad} error should mention bound: {err}"
        );
    }

    // Cap 1,024 accepted and exact at cap
    let mut csv_1024 = String::from("v\n");
    for i in 0..MAX_VALUE_COUNTS_LIMIT {
        writeln!(&mut csv_1024, "val_{i:04}").unwrap();
    }
    let at_max = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), MAX_VALUE_COUNTS_LIMIT)]))
        .analyze_bytes(csv_1024.as_bytes().to_vec(), FileFormat::Csv, "max.csv")
        .unwrap();
    match col_vc(&at_max, "v") {
        Some(ColumnValueCounts::Complete { limit, values, .. }) => {
            assert_eq!(*limit, MAX_VALUE_COUNTS_LIMIT);
            assert_eq!(values.len(), MAX_VALUE_COUNTS_LIMIT);
        }
        other => panic!("expected complete at 1024, got {other:?}"),
    }

    // One more exceeds and omits `values`
    let mut csv_1025 = csv_1024;
    writeln!(&mut csv_1025, "val_overflow").unwrap();
    let over_max = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), MAX_VALUE_COUNTS_LIMIT)]))
        .analyze_bytes(csv_1025.into_bytes(), FileFormat::Csv, "over.csv")
        .unwrap();
    let vc_json = serialized_vc(&over_max, "v");
    assert_eq!(
        vc_json,
        serde_json::json!({"state": "exceeded", "limit": 1024})
    );
    assert!(vc_json.get("values").is_none());

    // Merging two ColumnStates that each fit (<= 3) but together pass 3 gives Exceeded
    // and holds zero values.
    let plan = || ColumnPlan::for_text("v").with_value_counts_limit(Some(3));
    let mut left = ColumnState::bind(plan());
    left.observe_value("a");
    left.observe_value("b");
    assert_eq!(left.value_counts_held_count(), 2);

    let mut right = ColumnState::bind(plan());
    right.observe_value("c");
    right.observe_value("d");
    assert_eq!(right.value_counts_held_count(), 2);

    left.try_merge(&right).unwrap();
    assert_eq!(
        left.value_counts_held_count(),
        0,
        "exceeded state must release all values"
    );
    assert_eq!(
        left.finish_profile().value_counts,
        Some(ColumnValueCounts::exceeded(3))
    );
}

#[test]
fn report_forms_roundtrip_and_older_reports_load_absent() {
    let csv = "status,email,many\nactive,alice@example.com,v1\nactive,bob@example.org,v2\nclosed,carol@test.net,v3\n";
    let report = Profiler::new()
        .value_counts(BTreeMap::from([
            ("status".into(), 64),
            ("email".into(), 64),
            ("many".into(), 2),
        ]))
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "forms.csv")
        .unwrap();

    // Canonical Rust document round-trip
    let json = serde_json::to_string(&report).unwrap();
    let reloaded: ProfileReport = serde_json::from_str(&json).unwrap();
    for col in ["status", "email", "many"] {
        assert_eq!(col_vc(&reloaded, col), col_vc(&report, col));
    }

    // Flat summary round-trip
    let summary_json = report.summary_json().unwrap();
    let flat = FlatSummary::from_json(&summary_json).unwrap();
    for col in ["status", "email", "many"] {
        let flat_col = flat.columns.iter().find(|c| c.name == col).unwrap();
        assert_eq!(flat_col.value_counts.as_ref(), col_vc(&report, col));
    }

    // Older report JSON without `value_counts` loads with field absent (`None`)
    let mut older: Value = serde_json::from_str(&json).unwrap();
    for col in older["column_profiles"].as_array_mut().unwrap() {
        col.as_object_mut().unwrap().remove("value_counts");
    }
    older["analysis_settings"]
        .as_object_mut()
        .unwrap()
        .remove("value_counts");
    let older_report: ProfileReport = serde_json::from_value(older).unwrap();
    for col in &older_report.column_profiles {
        assert!(col.value_counts.is_none());
    }
}

#[test]
fn sensitive_withholding_and_no_leaks_without_patterns_pack() {
    let email_csv = "contact,tag\nalice@example.com,MARKER_TOKEN_7712\nbob@example.org,MARKER_TOKEN_7712\ncarol@test.net,plain\n";
    let mut wrong = Vec::new();
    for (label, packs) in [
        ("all packs", None),
        (
            "schema only (no patterns pack)",
            Some(vec![MetricPack::Schema]),
        ),
    ] {
        let mut profiler = Profiler::new().value_counts_columns(["contact", "tag"]);
        if let Some(packs) = packs {
            profiler = profiler.metric_packs(packs);
        }
        let report = profiler
            .analyze_bytes(email_csv.as_bytes().to_vec(), FileFormat::Csv, "pii.csv")
            .unwrap();
        let vc = col_vc(&report, "contact");
        if vc != Some(&ColumnValueCounts::withheld(64, "Email")) {
            wrong.push(format!("{label}: expected withheld Email, got {vc:?}"));
        }
        // Serialized report, findings, and check messages must not contain any email
        let report_json = serde_json::to_string(&report).unwrap();
        let findings_json = serde_json::to_string(&report.findings()).unwrap();
        let gate_allowed = QualityPolicy::new()
            .allowed_values("contact", ["other"])
            .evaluate(&report)
            .unwrap();
        let gate_new = QualityPolicy::new()
            .forbid_new_values(["contact"])
            .evaluate_against(&report, &ReportSide::from_report(&report))
            .unwrap();
        let gate_json = format!(
            "{} {}",
            serde_json::to_string(&gate_allowed).unwrap(),
            serde_json::to_string(&gate_new).unwrap()
        );
        for email in ["alice@example.com", "bob@example.org", "carol@test.net"] {
            if report_json.contains(email) {
                wrong.push(format!("{label}: email leaked into report JSON"));
            }
            if findings_json.contains(email) {
                wrong.push(format!("{label}: email leaked into findings"));
            }
            if gate_json.contains(email) {
                wrong.push(format!("{label}: email leaked into gate result"));
            }
        }
        // Marker in non-sensitive column must not leak into findings
        if findings_json.contains("MARKER_TOKEN_7712") {
            wrong.push(format!("{label}: marker leaked into findings"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn unsupported_container_column_is_refused() {
    let jsonl = "{\"meta\":{\"a\":1}}\n{\"meta\":{\"a\":2}}\n";
    let err = Profiler::new()
        .value_counts_columns(["meta"])
        .analyze_bytes(jsonl.as_bytes().to_vec(), FileFormat::Jsonl, "nested.jsonl")
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported value type"),
        "expected unsupported type error, got: {err}"
    );
}

#[test]
fn allowed_values_evidence_table_and_canonical_matching() {
    // 1. Unexpected value seen on full scan -> fail, top 5 with counts
    let mut csv_many_bad = String::from("v\n");
    for _ in 0..10 {
        csv_many_bad.push_str("ok\n");
    }
    for (bad, count) in [
        ("bad1", 9),
        ("bad2", 8),
        ("bad3", 7),
        ("bad4", 6),
        ("bad5", 5),
        ("bad6", 4),
        ("bad7", 3),
    ] {
        for _ in 0..count {
            writeln!(&mut csv_many_bad, "{bad}").unwrap();
        }
    }
    let rep_bad = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(csv_many_bad.into_bytes(), FileFormat::Csv, "bad.csv")
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["ok"])
        .evaluate(&rep_bad)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    let ev = res.checks[0].unexpected_values.as_ref().unwrap();
    assert_eq!(ev.distinct_unexpected, Some(7));
    assert_eq!(ev.unexpected_rows, Some(42));
    assert_eq!(ev.samples.len(), 5);
    assert_eq!(ev.samples[0], ValueCountItem::new("bad1", 9));
    assert_eq!(ev.samples[4], ValueCountItem::new("bad5", 5));

    // 2. Unexpected value seen on partial scan -> fail
    let rep_partial_bad = Profiler::new()
        .stop_when(StopCondition::MaxRows(2))
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\nok\nBAD\nok\nok\n".to_vec(), FileFormat::Csv, "pb.csv")
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["ok"])
        .evaluate(&rep_partial_bad)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    assert!(res.checks[0].message.contains("BAD"));

    // 3. Complete map, full scan, nothing outside set -> pass (also checks 1 == 1.0 == "1")
    let rep_clean = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(
            b"v\n1\n1.0\n1e0\n01\ntrue\nTRUE\n".to_vec(),
            FileFormat::Csv,
            "clean.csv",
        )
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["1.0", "01", "True"])
        .evaluate(&rep_clean)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Pass);

    // PolicyDocument canonicalization: 1, 1.0, "1" are identical
    let policy_doc =
        PolicyDocument::from_json(r#"{"allowed_values": {"v": [1, 1.0, "1", "01", true]}}"#)
            .unwrap();
    assert_eq!(
        policy_doc.evaluate(&rep_clean, None).unwrap().verdict,
        Verdict::Pass
    );

    // 4. Partial scan, nothing outside set -> inconclusive (full_source), pass (observed)
    let rep_partial_ok = Profiler::new()
        .stop_when(StopCondition::MaxRows(2))
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\nok\nok\nBAD\n".to_vec(), FileFormat::Csv, "po.csv")
        .unwrap();
    let res_full = QualityPolicy::new()
        .allowed_values("v", ["ok"])
        .evaluate(&rep_partial_ok)
        .unwrap();
    assert_eq!(res_full.verdict, Verdict::Inconclusive);
    assert!(matches!(
        res_full.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { .. })
    ));
    let res_obs = QualityPolicy::new()
        .scope(PolicyScope::Observed)
        .allowed_values("v", ["ok"])
        .evaluate(&rep_partial_ok)
        .unwrap();
    assert_eq!(res_obs.verdict, Verdict::Pass);

    // 5. Cap exceeded, cap >= allowed set size -> fail, counts only (no values)
    let rep_exceeded = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), 3)]))
        .analyze_bytes(b"v\na\nb\nc\nd\n".to_vec(), FileFormat::Csv, "ex.csv")
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["a", "b", "c"])
        .evaluate(&rep_exceeded)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    let ev = res.checks[0].unexpected_values.as_ref().unwrap();
    assert!(ev.samples.is_empty());
    assert_eq!(ev.limit, Some(3));
    assert_eq!(ev.allowed_count, 3);
    assert!(res.checks[0].message.contains("3"));

    // 6. Cap exceeded, allowed set larger than cap -> inconclusive, says to raise the cap
    let res = QualityPolicy::new()
        .allowed_values("v", ["a", "b", "c", "d", "e"])
        .evaluate(&rep_exceeded)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert_eq!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount)
    );
    assert!(
        res.checks[0].message.to_lowercase().contains("raise"),
        "{}",
        res.checks[0].message
    );

    // 7. Withheld -> inconclusive
    let rep_withheld = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(
            b"v\na@example.com\nb@example.org\nc@test.net\n".to_vec(),
            FileFormat::Csv,
            "w.csv",
        )
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["a@example.com"])
        .evaluate(&rep_withheld)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert_eq!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );

    // 8. Not requested -> inconclusive
    let rep_unrequested = Profiler::new()
        .analyze_bytes(b"v\na\nb\n".to_vec(), FileFormat::Csv, "nr.csv")
        .unwrap();
    let res = QualityPolicy::new()
        .allowed_values("v", ["a", "b"])
        .evaluate(&rep_unrequested)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert_eq!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::NotAssessed)
    );
}

#[test]
fn forbid_new_values_evidence_matrix() {
    let policy = QualityPolicy::new().forbid_new_values(["v"]);
    let full_base = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\na\nb\nc\n".to_vec(), FileFormat::Csv, "base.csv")
        .unwrap();
    let base_side = ReportSide::from_report(&full_base);

    // A value that disappeared passes!
    let shrunk = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\na\nb\n".to_vec(), FileFormat::Csv, "shrunk.csv")
        .unwrap();
    assert_eq!(
        policy
            .evaluate_against(&shrunk, &base_side)
            .unwrap()
            .verdict,
        Verdict::Pass
    );

    // Baseline without a map -> inconclusive
    let no_map_base = Profiler::new()
        .analyze_bytes(b"v\na\nb\n".to_vec(), FileFormat::Csv, "nb.csv")
        .unwrap();
    assert_eq!(
        policy
            .evaluate_against(&shrunk, &ReportSide::from_report(&no_map_base))
            .unwrap()
            .verdict,
        Verdict::Inconclusive
    );

    // Partial baseline -> inconclusive even when current has a value not in partial baseline
    let partial_base = Profiler::new()
        .stop_when(StopCondition::MaxRows(1))
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\na\nb\n".to_vec(), FileFormat::Csv, "pb.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&shrunk, &ReportSide::from_report(&partial_base))
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert!(matches!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::EvidenceIncomplete { .. })
    ));

    // Baseline exceeded -> inconclusive
    let exceeded_base = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), 2)]))
        .analyze_bytes(b"v\na\nb\nc\n".to_vec(), FileFormat::Csv, "eb.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&shrunk, &ReportSide::from_report(&exceeded_base))
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert_eq!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount)
    );

    // Current exceeded with limit >= baseline count (3 >= 3) -> fail (counts only)
    let exceeded_curr_fail = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), 3)]))
        .analyze_bytes(b"v\na\nb\nc\nd\n".to_vec(), FileFormat::Csv, "ecf.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&exceeded_curr_fail, &base_side)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    assert!(
        res.checks[0]
            .unexpected_values
            .as_ref()
            .unwrap()
            .samples
            .is_empty()
    );

    // Current exceeded with limit < baseline count (2 < 3) -> inconclusive (raise cap)
    let exceeded_curr_inc = Profiler::new()
        .value_counts(BTreeMap::from([("v".into(), 2)]))
        .analyze_bytes(b"v\na\nb\nc\n".to_vec(), FileFormat::Csv, "eci.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&exceeded_curr_inc, &base_side)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);
    assert_eq!(
        res.checks[0].status,
        CheckStatus::NotEvaluated(NotEvaluated::ApproximateCount)
    );

    // Withheld on either side -> inconclusive, no values leaked
    let withheld = Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(
            b"v\na@example.com\nb@example.org\nc@test.net\n".to_vec(),
            FileFormat::Csv,
            "w.csv",
        )
        .unwrap();
    assert_eq!(
        policy
            .evaluate_against(&shrunk, &ReportSide::from_report(&withheld))
            .unwrap()
            .verdict,
        Verdict::Inconclusive
    );
    assert_eq!(
        policy
            .evaluate_against(&withheld, &base_side)
            .unwrap()
            .verdict,
        Verdict::Inconclusive
    );

    // Partial current scan: new value seen -> fail; no new value -> inconclusive
    let partial_curr_new = Profiler::new()
        .stop_when(StopCondition::MaxRows(2))
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\na\nNEW\nc\n".to_vec(), FileFormat::Csv, "pcn.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&partial_curr_new, &base_side)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Fail);
    assert!(res.checks[0].message.contains("NEW"));

    let partial_curr_ok = Profiler::new()
        .stop_when(StopCondition::MaxRows(2))
        .value_counts_columns(["v"])
        .analyze_bytes(b"v\na\nb\nNEW\n".to_vec(), FileFormat::Csv, "pco.csv")
        .unwrap();
    let res = policy
        .evaluate_against(&partial_curr_ok, &base_side)
        .unwrap();
    assert_eq!(res.verdict, Verdict::Inconclusive);

    // Flat summary baseline round-trip works for forbid_new_values
    let flat_side = ReportSide::from_summary_json(&full_base.summary_json().unwrap()).unwrap();
    assert_eq!(
        policy
            .evaluate_against(&shrunk, &flat_side)
            .unwrap()
            .verdict,
        Verdict::Pass
    );
}

fn slash_report(rows: &[&str]) -> dataprof::ProfileReport {
    let csv = format!("v\n{}\n", rows.join("\n"));
    Profiler::new()
        .value_counts_columns(["v"])
        .analyze_bytes(csv.into_bytes(), FileFormat::Csv, "slash.csv")
        .unwrap()
}

/// `03/04/2026` is 4 March in a month-first column, so the allowed list must be
/// read in the column's order, and two reports read in different orders must
/// not be compared date by date.
#[test]
fn slash_dates_are_compared_in_the_order_the_column_was_read_in() {
    let us = slash_report(&["03/04/2026", "03/25/2026"]);
    let eu = slash_report(&["03/04/2026", "25/03/2026"]);
    let ambiguous = slash_report(&["03/04/2026"]);
    let mut wrong = Vec::new();
    for (name, report, allowed, expected) in [
        ("us", &us, vec!["03/04/2026", "03/25/2026"], Verdict::Pass),
        (
            "us iso",
            &us,
            vec!["2026-03-04", "2026-03-25"],
            Verdict::Pass,
        ),
        (
            "us, other day",
            &us,
            vec!["04/03/2026", "03/25/2026"],
            Verdict::Fail,
        ),
        ("eu", &eu, vec!["03/04/2026", "25/03/2026"], Verdict::Pass),
        (
            "eu iso",
            &eu,
            vec!["2026-04-03", "2026-03-25"],
            Verdict::Pass,
        ),
        (
            "ambiguous",
            &ambiguous,
            vec!["03/04/2026", "03/25/2026"],
            Verdict::Pass,
        ),
    ] {
        let verdict = QualityPolicy::new()
            .allowed_values("v", allowed)
            .evaluate(report)
            .unwrap()
            .verdict;
        if verdict != expected {
            wrong.push((name, verdict));
        }
    }

    let policy = QualityPolicy::new().forbid_new_values(["v"]);
    let us_flipped = slash_report(&["04/03/2026", "03/25/2026"]);
    let ambiguous_and_new = slash_report(&["03/04/2026", "ND"]);
    for (name, current, baseline, expected) in [
        ("same order", &us, &us, Verdict::Pass),
        (
            "assumed after month-first",
            &ambiguous,
            &us,
            Verdict::Inconclusive,
        ),
        (
            "month-first after assumed",
            &us,
            &ambiguous,
            Verdict::Inconclusive,
        ),
        // 4 March read twice, from different dates: a pass would be false.
        (
            "false match",
            &ambiguous,
            &us_flipped,
            Verdict::Inconclusive,
        ),
        ("both settled", &eu, &us, Verdict::Fail),
        ("a new plain value", &ambiguous_and_new, &us, Verdict::Fail),
    ] {
        for side in [
            ReportSide::from_report(baseline),
            ReportSide::from_summary_json(&baseline.summary_json().unwrap()).unwrap(),
        ] {
            let result = policy.evaluate_against(current, &side).unwrap();
            if result.verdict != expected {
                wrong.push((name, result.verdict));
            }
            if name == "a new plain value" {
                let evidence = result.checks[0].unexpected_values.as_ref().unwrap();
                assert_eq!(evidence.samples, vec![ValueCountItem::new("ND", 1)]);
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// Rows not read may settle the order the other way, so on a partial scan a
/// date outside the set is not a failure yet; a plain value is.
#[test]
fn an_unsettled_slash_order_is_undecided_on_a_partial_scan() {
    let partial = |rows: &[&str]| {
        let csv = format!("v\n{}\n03/25/2026\n", rows.join("\n"));
        Profiler::new()
            .value_counts_columns(["v"])
            .stop_when(StopCondition::MaxRows(rows.len() as u64))
            .analyze_bytes(csv.into_bytes(), FileFormat::Csv, "partial.csv")
            .unwrap()
    };
    let baseline = slash_report(&["2026-03-04"]);
    for (rows, expected) in [
        (&["03/04/2026"][..], Verdict::Inconclusive),
        (&["03/04/2026", "ND"][..], Verdict::Fail),
    ] {
        let report = partial(rows);
        let allowed = QualityPolicy::new().allowed_values("v", ["2026-03-04"]);
        assert_eq!(allowed.evaluate(&report).unwrap().verdict, expected);
        let new = QualityPolicy::new().forbid_new_values(["v"]);
        let side = ReportSide::from_report(&baseline);
        assert_eq!(
            new.evaluate_against(&report, &side).unwrap().verdict,
            expected
        );
    }
}

#[test]
fn a_long_unexpected_value_is_cut_in_the_message_only() {
    let long = "é".repeat(5_000);
    let result = QualityPolicy::new()
        .allowed_values("v", ["ok"])
        .evaluate(&slash_report(&[&long]))
        .unwrap();
    let check = &result.checks[0];
    assert!(check.message.chars().count() < 200, "{}", check.message);
    assert_eq!(
        check.unexpected_values.as_ref().unwrap().samples[0].value,
        long
    );
}

/// Every route withholds what the `sensitive_pattern` finding reports, and the
/// finding needs the `+` that the canonical value drops.
#[test]
fn a_signed_phone_column_is_withheld() {
    let report = slash_report(&["+393331234567", "+393331234568", "+393331234569"]);
    assert_eq!(
        col_vc(&report, "v"),
        Some(&ColumnValueCounts::withheld(64, "Phone (IT)"))
    );
}

/// `01/02/2026` and `02/01/2026` with their ISO twins are two dates read day
/// first and one read month first, so passing the cap can depend on the order.
#[test]
fn an_exceeded_cap_that_depends_on_the_slash_order_is_undecided() {
    let rows = "v\n01/02/2026\n2026-01-02\n01/25/2026\n";
    let profile = |csv: &str, max_rows| {
        let mut profiler = Profiler::new().value_counts(BTreeMap::from([("v".to_string(), 1)]));
        if let Some(rows) = max_rows {
            profiler = profiler.stop_when(StopCondition::MaxRows(rows));
        }
        profiler
            .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "cap.csv")
            .unwrap()
    };
    let partial = profile(rows, Some(2));
    assert_eq!(
        col_vc(&partial, "v"),
        Some(&ColumnValueCounts::exceeded_in_order(
            1,
            Some(SlashDateOrder::AssumedDayFirst)
        ))
    );
    let allowed = QualityPolicy::new().allowed_values("v", ["2026-01-02"]);
    assert_eq!(
        allowed.evaluate(&partial).unwrap().verdict,
        Verdict::Inconclusive
    );
    let baseline = slash_report(&["2026-01-02"]);
    let new = QualityPolicy::new().forbid_new_values(["v"]);
    assert_eq!(
        new.evaluate_against(&partial, &ReportSide::from_report(&baseline))
            .unwrap()
            .verdict,
        Verdict::Inconclusive
    );
    // Past the cap in both readings, the failure holds whatever is left unread.
    let both = profile("v\na\nb\n01/25/2026\n", Some(2));
    assert_eq!(col_vc(&both, "v"), Some(&ColumnValueCounts::exceeded(1)));
    assert_eq!(allowed.evaluate(&both).unwrap().verdict, Verdict::Fail);
}

#[test]
fn the_expected_count_follows_the_reading_of_the_column() {
    let result = QualityPolicy::new()
        .allowed_values("v", ["03/04/2026", "2026-03-04", "03/25/2026"])
        .evaluate(&slash_report(&["03/04/2026", "03/25/2026", "ND"]))
        .unwrap();
    let evidence = result.checks[0].unexpected_values.as_ref().unwrap();
    assert_eq!(evidence.allowed_count, 2);
}

/// Rows read without counting leave no complete map, and a collection keeps the
/// cap it was configured with for a column the other one introduces.
#[test]
fn merging_under_different_requests_never_claims_a_complete_map() {
    use dataprof_runtime::streaming_stats::StreamingColumnCollection;

    let state = |limit, value: &str| {
        let mut state = ColumnState::bind(ColumnPlan::for_text("v").with_value_counts_limit(limit));
        state.observe_value(value);
        state
    };
    for (left, right) in [(Some(64), None), (None, Some(64))] {
        let mut merged = state(left, "a");
        merged.merge(&state(right, "b"));
        assert_eq!(merged.plan().value_counts_limit, None);
    }

    let collection = |limit: usize, values: &[&str]| {
        let mut collection = StreamingColumnCollection::new()
            .with_value_counts(&BTreeMap::from([("v".to_string(), limit)]));
        for value in values {
            collection.process_record(&["v".to_string()], [value.to_string()]);
        }
        collection
    };
    let mut narrow = collection(1, &[]);
    narrow.merge(collection(2, &["a", "b"]));
    let state = narrow.get_column_state("v").unwrap();
    assert_eq!(state.plan().value_counts_limit, Some(1));
    assert_eq!(state.value_counts_held_count(), 0);
}

#[test]
fn a_standalone_analyzer_refuses_a_type_it_cannot_count() {
    use arrow::datatypes::{DataType, TimeUnit};
    let options =
        AnalysisOptions::default().with_value_counts(BTreeMap::from([("v".to_string(), 64)]));
    let analyzer = |data_type| {
        dataprof_parquet::record_batch_analyzer::ColumnAnalyzer::new_with_options(
            "v", &data_type, &options,
        )
    };
    assert!(analyzer(DataType::Duration(TimeUnit::Second)).is_err());
    assert!(analyzer(DataType::Int64).is_ok());
}
