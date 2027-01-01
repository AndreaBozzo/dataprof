//! Grouped profiles (`group_by`, `group_limit`) across every route, key
//! class, slash-date order, partition merge, cap, partial scan, schema, and
//! sensitivity rule (#1154).

use std::collections::BTreeMap;
use std::io::{Cursor, Write as _};
use std::sync::Arc;

use dataprof::{
    AnalysisOptions, ColumnStats, DEFAULT_GROUP_LIMIT, FileFormat, GROUP_EXACT_DISTINCT_LIMIT,
    MAX_GROUP_LIMIT, MetricPack, NaiveDate, NullValues, ProfileGroups, ProfileReport, Profiler,
    QualityPolicy, ReportDelta, SlashDateOrder, StopCondition, Verdict,
    analyze_csv_file_with_options,
};
use dataprof_core::ingested::IngestedCell;
use dataprof_runtime::StreamingColumnCollection;
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::{Value, json};
use tempfile::NamedTempFile;

fn temp_file(suffix: &str, contents: impl AsRef<[u8]>) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(contents.as_ref()).unwrap();
    file.flush().unwrap();
    file
}

fn committed_schema() -> Value {
    serde_json::from_str(include_str!(
        "../../docs/schema/profile-report.v1.schema.json"
    ))
    .expect("valid profile report schema")
}

fn strip_native_type(col: &mut Value) {
    if let Some(obj) = col.as_object_mut() {
        obj.remove("native_type");
        obj.remove("has_native_dates");
    }
}

fn normalized_groups(report: &ProfileReport) -> Value {
    let mut doc = serde_json::to_value(report).unwrap();
    let mut groups = doc.get_mut("groups").cloned().unwrap_or(Value::Null);
    if let Some(items) = groups.get_mut("items").and_then(Value::as_array_mut) {
        for item in items {
            if let Some(cols) = item
                .get_mut("column_profiles")
                .and_then(Value::as_array_mut)
            {
                for col in cols {
                    strip_native_type(col);
                }
            }
        }
    }
    groups
}

fn normalized_column_profiles(report: &ProfileReport) -> Vec<Value> {
    let mut cols = serde_json::to_value(&report.column_profiles)
        .unwrap()
        .as_array()
        .unwrap()
        .clone();
    for col in &mut cols {
        strip_native_type(col);
    }
    cols
}

fn collect_group_mismatches(
    route_name: &str,
    actual: &Value,
    expected: &Value,
    wrong: &mut Vec<String>,
) {
    if actual.get("state") != expected.get("state")
        || actual.get("columns") != expected.get("columns")
        || actual.get("limit") != expected.get("limit")
        || actual.get("slash_date_order") != expected.get("slash_date_order")
    {
        wrong.push(format!(
            "({route_name}, <header>, <all>): got {actual}, want {expected}"
        ));
        return;
    }
    let Some(got_items) = actual.get("items").and_then(Value::as_array) else {
        if expected.get("items").is_some() {
            wrong.push(format!("({route_name}, <items>, <all>): missing items"));
        }
        return;
    };
    let want_items = expected["items"].as_array().unwrap();
    if got_items.len() != want_items.len() {
        wrong.push(format!(
            "({route_name}, <count>, <all>): got {} groups, want {}",
            got_items.len(),
            want_items.len()
        ));
        return;
    }
    for (got_item, want_item) in got_items.iter().zip(want_items) {
        let key_label = want_item["key"].to_string();
        if got_item["key"] != want_item["key"] || got_item["rows"] != want_item["rows"] {
            wrong.push(format!(
                "({route_name}, {key_label}, <meta>): got key={} rows={}, want key={} rows={}",
                got_item["key"], got_item["rows"], want_item["key"], want_item["rows"]
            ));
            continue;
        }
        let got_cols = got_item["column_profiles"].as_array().unwrap();
        let want_cols = want_item["column_profiles"].as_array().unwrap();
        if got_cols.len() != want_cols.len() {
            wrong.push(format!(
                "({route_name}, {key_label}, <cols>): got {} columns, want {}",
                got_cols.len(),
                want_cols.len()
            ));
            continue;
        }
        for (got_col, want_col) in got_cols.iter().zip(want_cols) {
            let col_name = want_col["name"].as_str().unwrap_or("?");
            if got_col != want_col {
                wrong.push(format!(
                    "({route_name}, {key_label}, {col_name}):\n  got:  {got_col}\n  want: {want_col}"
                ));
            }
        }
    }
}

#[test]
fn default_report_omits_groups_and_analysis_settings_key() {
    let csv = "region,amount\nEMEA,10\nAPAC,20\n";
    let file = temp_file(".csv", csv);
    let report = Profiler::new().analyze_file(file.path()).unwrap();
    assert!(report.groups.is_none());

    let doc = serde_json::to_value(&report).unwrap();
    assert!(doc.get("groups").is_none());
    assert!(doc["analysis_settings"].get("group_by").is_none());

    let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
    assert!(summary.get("groups").is_none());
    assert!(summary["analysis_settings"].get("group_by").is_none());
}

#[test]
fn issue_1154_segment_swap_and_stale_entity_cases() {
    let ref_date = NaiveDate::from_ymd_opt(2026, 6, 20).unwrap();

    // Case 1: Swapping amounts between segment A and segment B leaves
    // whole-table statistics and quality identical, while groups show the swap.
    let before_csv = concat!(
        "segment,amount\n",
        "A,100\nA,200\nA,200\n",
        "B,1000\nB,2000\nB,2000\n",
    );
    let after_csv = concat!(
        "segment,amount\n",
        "A,1000\nA,2000\nA,2000\n",
        "B,100\nB,200\nB,200\n",
    );
    let before = Profiler::new()
        .reference_date(ref_date)
        .group_by("segment")
        .analyze_bytes(
            before_csv.as_bytes().to_vec(),
            FileFormat::Csv,
            "before.csv",
        )
        .unwrap();
    let after = Profiler::new()
        .reference_date(ref_date)
        .group_by("segment")
        .analyze_bytes(after_csv.as_bytes().to_vec(), FileFormat::Csv, "after.csv")
        .unwrap();

    // Whole-table profiles and quality score are unchanged, and compare() sees no drift.
    assert_eq!(
        serde_json::to_value(&before.column_profiles).unwrap(),
        serde_json::to_value(&after.column_profiles).unwrap()
    );
    assert_eq!(before.quality_score(), after.quality_score());
    let delta = ReportDelta::between(&before, &after);
    assert_eq!(delta.quality_score.abs, Some(0.0));
    assert!(
        delta
            .columns
            .iter()
            .all(|col| col.fingerprint_changed == Some(false))
    );

    // Groups expose the swap: A's amount sum (rows * mean) moved 500 -> 5,000 and B moved 5,000 -> 500.
    let group_total = |report: &ProfileReport, key: &str| -> f64 {
        let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
            panic!("expected complete groups");
        };
        let item = items
            .iter()
            .find(|g| g.key == [Some(key.to_string())])
            .unwrap();
        let amount = item
            .column_profiles
            .iter()
            .find(|c| c.name == "amount")
            .unwrap();
        let ColumnStats::Numeric(stats) = &amount.stats else {
            panic!("expected numeric stats");
        };
        stats.mean * item.rows as f64
    };
    assert!((group_total(&before, "A") - 500.0).abs() < 1e-6);
    assert!((group_total(&before, "B") - 5000.0).abs() < 1e-6);
    assert!((group_total(&after, "A") - 5000.0).abs() < 1e-6);
    assert!((group_total(&after, "B") - 500.0).abs() < 1e-6);

    // Case 2: One entity stopped updating 15 days ago while another is current.
    let stale_csv = concat!(
        "country,date,cases\n",
        "DE,2026-06-19,10\nDE,2026-06-20,12\n",
        "IT,2026-06-04,20\nIT,2026-06-05,22\n",
    );
    let report = Profiler::new()
        .reference_date(ref_date)
        .group_by("country")
        .analyze_bytes(stale_csv.as_bytes().to_vec(), FileFormat::Csv, "daily.csv")
        .unwrap();

    // Whole-table max_date_age = 3 passes because DE has 2026-06-20.
    let policy = QualityPolicy::new().max_date_age("date", 3);
    assert_eq!(policy.evaluate(&report).unwrap().verdict, Verdict::Pass);

    // Grouped by country, IT's newest date is 15 days before ref_date.
    let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
        panic!("expected complete groups");
    };
    let it = items
        .iter()
        .find(|g| g.key == [Some("IT".to_string())])
        .unwrap();
    let it_date = it
        .column_profiles
        .iter()
        .find(|c| c.name == "date")
        .unwrap();
    let ColumnStats::DateTime(dt) = &it_date.stats else {
        panic!("expected datetime stats");
    };
    assert_eq!(dt.max_datetime, "2026-06-05");
    let max_d = NaiveDate::parse_from_str(&dt.max_datetime, "%Y-%m-%d").unwrap();
    assert_eq!((ref_date - max_d).num_days(), 15);
}

#[test]
fn route_parity_and_same_as_slicing_across_all_rust_routes() {
    let ref_date = NaiveDate::from_ymd_opt(2026, 6, 1).unwrap();
    let csv = concat!(
        "region,amount,note,when\n",
        "EMEA,10,alpha,2026-05-01\n",
        "EMEA,20,beta,2026-05-02\n",
        "APAC,100,gamma,2026-05-10\n",
        "APAC,200,delta,2026-05-12\n",
        "APAC,,epsilon,\n",
        ",5,missing_key,2026-05-03\n",
        "NULL,15,null_token,2026-05-04\n",
    );
    let json_rows = [
        r#"{"region":"EMEA","amount":10,"note":"alpha","when":"2026-05-01"}"#,
        r#"{"region":"EMEA","amount":20,"note":"beta","when":"2026-05-02"}"#,
        r#"{"region":"APAC","amount":100,"note":"gamma","when":"2026-05-10"}"#,
        r#"{"region":"APAC","amount":200,"note":"delta","when":"2026-05-12"}"#,
        r#"{"region":"APAC","amount":null,"note":"epsilon","when":null}"#,
        r#"{"region":null,"amount":5,"note":"missing_key","when":"2026-05-03"}"#,
        r#"{"region":null,"amount":15,"note":"null_token","when":"2026-05-04"}"#,
    ];
    let json_text = format!("[{}]", json_rows.join(","));
    let jsonl_text = json_rows.join("\n");

    let csv_file = temp_file(".csv", csv);
    let json_file = temp_file(".json", &json_text);
    let jsonl_file = temp_file(".jsonl", &jsonl_text);

    let profiler = || Profiler::new().reference_date(ref_date).group_by("region");
    let options = AnalysisOptions::default()
        .with_reference_date(Some(ref_date))
        .with_group_by(Some("region".into()));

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
            Some("EMEA"),
            Some("EMEA"),
            Some("APAC"),
            Some("APAC"),
            Some("APAC"),
            None,
            Some("NULL"),
        ],
        vec![
            Some("10"),
            Some("20"),
            Some("100"),
            Some("200"),
            None,
            Some("5"),
            Some("15"),
        ],
        vec![
            Some("alpha"),
            Some("beta"),
            Some("gamma"),
            Some("delta"),
            Some("epsilon"),
            Some("missing_key"),
            Some("null_token"),
        ],
        vec![
            Some("2026-05-01"),
            Some("2026-05-02"),
            Some("2026-05-10"),
            Some("2026-05-12"),
            None,
            Some("2026-05-03"),
            Some("2026-05-04"),
        ],
    ];
    let rows_report = profiler()
        .analyze_rows(
            ["region", "amount", "note", "when"]
                .into_iter()
                .map(String::from)
                .collect(),
            row_cols,
            7,
            |col, row| match col[row] {
                Some(v) => IngestedCell::present_text(v),
                None => IngestedCell::null(),
            },
            |row_count, column_count| dataprof::DataSource::DataFrame {
                name: "rows".into(),
                source_library: dataprof::DataFrameLibrary::Custom("rust".into()),
                row_count,
                column_count,
                memory_bytes: None,
                columns_declared: Some(true),
            },
        )
        .unwrap();
    routes.push(("In-memory rows".into(), rows_report));

    #[cfg(feature = "parquet")]
    {
        use dataprof::arrow::array::{Date32Array, Int64Array, RecordBatch, StringArray};
        use dataprof::arrow::datatypes::{DataType as ArrowType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("region", ArrowType::Utf8, true),
            Field::new("amount", ArrowType::Int64, true),
            Field::new("note", ArrowType::Utf8, true),
            Field::new("when", ArrowType::Date32, true),
        ]));
        let day = |y: i32, m: u32, d: u32| {
            NaiveDate::from_ymd_opt(y, m, d).unwrap().num_days_from_ce()
                - NaiveDate::from_ymd_opt(1970, 1, 1)
                    .unwrap()
                    .num_days_from_ce()
        };
        use chrono::Datelike;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    Some("EMEA"),
                    Some("EMEA"),
                    Some("APAC"),
                    Some("APAC"),
                    Some("APAC"),
                    None,
                    Some("NULL"),
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(100),
                    Some(200),
                    None,
                    Some(5),
                    Some(15),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("alpha"),
                    Some("beta"),
                    Some("gamma"),
                    Some("delta"),
                    Some("epsilon"),
                    Some("missing_key"),
                    Some("null_token"),
                ])),
                Arc::new(Date32Array::from(vec![
                    Some(day(2026, 5, 1)),
                    Some(day(2026, 5, 2)),
                    Some(day(2026, 5, 10)),
                    Some(day(2026, 5, 12)),
                    None,
                    Some(day(2026, 5, 3)),
                    Some(day(2026, 5, 4)),
                ])),
            ],
        )
        .unwrap();

        // Multi-batch Arrow (split 2, 3, 2 rows so groups span batches and a key starts in batch 2)
        let batches = vec![
            Ok::<_, dataprof::arrow::error::ArrowError>(batch.slice(0, 2)),
            Ok(batch.slice(2, 3)),
            Ok(batch.slice(5, 2)),
        ];
        routes.push((
            "Arrow batches".into(),
            profiler()
                .analyze_batches(schema.clone(), batches, "arrow")
                .unwrap(),
        ));

        let mut pq_bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut pq_bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let pq_file = temp_file(".parquet", &pq_bytes);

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
    }

    // Build expected groups by slicing CSV rows per group and profiling each slice separately.
    let slice_profile = |rows_csv: &str| {
        let mut limits = BTreeMap::new();
        for col in ["region", "amount", "note", "when"] {
            limits.insert(col.to_string(), GROUP_EXACT_DISTINCT_LIMIT);
        }
        Profiler::new()
            .reference_date(ref_date)
            .unique_count_exact_limits(limits)
            .analyze_bytes(rows_csv.as_bytes().to_vec(), FileFormat::Csv, "slice.csv")
            .unwrap()
    };
    let apac_slice = slice_profile(concat!(
        "region,amount,note,when\n",
        "APAC,100,gamma,2026-05-10\n",
        "APAC,200,delta,2026-05-12\n",
        "APAC,,epsilon,\n",
    ));
    let emea_slice = slice_profile(concat!(
        "region,amount,note,when\n",
        "EMEA,10,alpha,2026-05-01\n",
        "EMEA,20,beta,2026-05-02\n",
    ));
    let null_slice = slice_profile(concat!(
        "region,amount,note,when\n",
        ",5,missing_key,2026-05-03\n",
        "NULL,15,null_token,2026-05-04\n",
    ));

    let expected_groups = json!({
        "state": "complete",
        "columns": ["region"],
        "limit": DEFAULT_GROUP_LIMIT,
        "items": [
            {
                "key": ["APAC"],
                "rows": 3,
                "column_profiles": normalized_column_profiles(&apac_slice),
            },
            {
                "key": ["EMEA"],
                "rows": 2,
                "column_profiles": normalized_column_profiles(&emea_slice),
            },
            {
                "key": [null],
                "rows": 2,
                "column_profiles": normalized_column_profiles(&null_slice),
            },
        ]
    });

    let mut wrong = Vec::new();
    for (route_name, report) in &routes {
        let got = normalized_groups(report);
        collect_group_mismatches(route_name, &got, &expected_groups, &mut wrong);
    }
    assert!(
        wrong.is_empty(),
        "Route / same-as-slicing mismatches:\n{}",
        wrong.join("\n")
    );
}

#[test]
fn canonical_keys_null_values_short_csv_and_late_json_columns() {
    // Canonical key equivalences, distinctions, and custom null_values keeping ""
    let csv = concat!(
        "k,v\n",
        "1,10\n",
        "1.0,20\n",
        "1e0,30\n",
        "01,40\n",
        "true,50\n",
        "TRUE,60\n",
        " EMEA,70\n",
        "EMEA ,80\n",
        "EMEA,90\n",
        "emea,100\n",
        ",110\n",
        "NONE_MARK,120\n",
    );
    let report = Profiler::new()
        .null_values(NullValues::replace(["NONE_MARK"]))
        .group_by("k")
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "keys.csv")
        .unwrap();
    let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    let got: Vec<(Option<String>, usize)> =
        items.iter().map(|g| (g.key[0].clone(), g.rows)).collect();
    assert_eq!(
        got,
        vec![
            (Some("".into()), 1),
            (Some(" EMEA".into()), 1),
            (Some("01".into()), 1),
            (Some("1".into()), 3),
            (Some("EMEA".into()), 1),
            (Some("EMEA ".into()), 1),
            (Some("emea".into()), 1),
            (Some("true".into()), 2),
            (None, 1),
        ]
    );

    // Short CSV row without key field goes into [null] group
    let short_csv = "id,k,v\n1\n2,A,10\n";
    for (route, report) in [
        (
            "CSV bytes",
            Profiler::new()
                .group_by("k")
                .analyze_bytes(short_csv.as_bytes().to_vec(), FileFormat::Csv, "short.csv")
                .unwrap(),
        ),
        (
            "CSV reader",
            Profiler::new()
                .group_by("k")
                .analyze_reader(
                    Cursor::new(short_csv.as_bytes()),
                    FileFormat::Csv,
                    "short.csv",
                )
                .unwrap(),
        ),
    ] {
        let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
            panic!("{route}: expected complete");
        };
        let keys: Vec<(Option<String>, usize)> =
            items.iter().map(|g| (g.key[0].clone(), g.rows)).collect();
        assert_eq!(keys, vec![(Some("A".into()), 1), (None, 1)], "{route}");
    }

    // JSON record without the key field (even before the key first appears!)
    // and a late column appearing only in a later record.
    let jsonl = concat!(
        "{\"v\":10}\n",
        "{\"k\":\"A\",\"v\":20}\n",
        "{\"k\":\"A\",\"v\":30,\"late\":\"hi\"}\n",
        "{\"k\":\"B\",\"v\":40}\n",
    );
    let report = Profiler::new()
        .group_by("k")
        .analyze_bytes(jsonl.as_bytes().to_vec(), FileFormat::Jsonl, "late.jsonl")
        .unwrap();
    let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    assert_eq!(items.len(), 3);
    // Group order: A, B, null
    assert_eq!(items[0].key, [Some("A".into())]);
    assert_eq!(items[0].rows, 2);
    assert_eq!(items[1].key, [Some("B".into())]);
    assert_eq!(items[1].rows, 1);
    assert_eq!(items[2].key, [None]);
    assert_eq!(items[2].rows, 1);
    // Every group has all 3 columns in table order ["v", "k", "late"] with accurate null counts
    for item in items {
        let names: Vec<&str> = item
            .column_profiles
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["v", "k", "late"]);
    }
    // Group A had 1 prior row before "late" appeared -> total 2, null 1
    assert_eq!(items[0].column_profiles[2].total_count, 2);
    assert_eq!(items[0].column_profiles[2].null_count, 1);
    // Group B never saw "late" -> total 1, null 1
    assert_eq!(items[1].column_profiles[2].total_count, 1);
    assert_eq!(items[1].column_profiles[2].null_count, 1);
    // Group [null] never saw "k" or "late" -> both total 1, null 1
    assert_eq!(items[2].column_profiles[1].total_count, 1);
    assert_eq!(items[2].column_profiles[1].null_count, 1);
    assert_eq!(items[2].column_profiles[2].total_count, 1);
    assert_eq!(items[2].column_profiles[2].null_count, 1);
}

#[test]
fn slash_date_keys_merge_under_final_order() {
    // Month-first order decided by 12/31/2026: 03/04/2026 and 2026-03-04 must be ONE group.
    let csv = concat!(
        "d,amount\n",
        "03/04/2026,10\n",
        "2026-03-04,30\n",
        "12/31/2026,50\n",
    );
    let mut wrong = Vec::new();
    for (route, report) in [
        (
            "CSV bytes",
            Profiler::new()
                .group_by("d")
                .group_limit(2)
                .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "mf.csv")
                .unwrap(),
        ),
        (
            "CSV reader",
            Profiler::new()
                .group_by("d")
                .group_limit(2)
                .analyze_reader(Cursor::new(csv.as_bytes()), FileFormat::Csv, "mf.csv")
                .unwrap(),
        ),
    ] {
        let ProfileGroups::Complete {
            items,
            slash_date_order,
            ..
        } = report.groups.as_ref().unwrap()
        else {
            wrong.push(format!("{route}: expected complete under cap 2"));
            continue;
        };
        if *slash_date_order != Some(SlashDateOrder::MonthFirst) {
            wrong.push(format!("{route}: got order {slash_date_order:?}"));
        }
        if items.len() != 2 || items[0].key != [Some("2026-03-04".into())] || items[0].rows != 2 {
            wrong.push(format!("{route}: unexpected merged group {items:?}"));
            continue;
        }
        let ColumnStats::Numeric(stats) = &items[0].column_profiles[1].stats else {
            wrong.push(format!("{route}: expected numeric amount stats"));
            continue;
        };
        if (stats.mean - 20.0).abs() > 1e-9 {
            wrong.push(format!("{route}: mean got {}, want 20.0", stats.mean));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // Day-first order decided by 31/12/2026: 03/04/2026 != 2026-03-04 -> 3 groups -> cap 2 exceeded.
    let day_first_csv = concat!(
        "d,amount\n",
        "03/04/2026,10\n",
        "2026-03-04,30\n",
        "31/12/2026,50\n",
    );
    let report = Profiler::new()
        .group_by("d")
        .group_limit(2)
        .analyze_bytes(day_first_csv.as_bytes().to_vec(), FileFormat::Csv, "df.csv")
        .unwrap();
    assert!(matches!(
        report.groups,
        Some(ProfileGroups::Exceeded {
            limit: 2,
            slash_date_order: Some(SlashDateOrder::DayFirst),
            ..
        })
    ));
}

#[test]
fn caps_drop_memory_and_keep_whole_table_identical() {
    let csv = "g,v\na,1\nb,2\nc,3\nd,4\n";
    let ungrouped = Profiler::new()
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "c.csv")
        .unwrap();
    let exact = Profiler::new()
        .group_by("g")
        .group_limit(4)
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "c.csv")
        .unwrap();
    let exceeded = Profiler::new()
        .group_by("g")
        .group_limit(3)
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "c.csv")
        .unwrap();

    assert!(matches!(
        exact.groups,
        Some(ProfileGroups::Complete {
            limit: 4,
            ref items,
            ..
        }) if items.len() == 4
    ));
    assert!(matches!(
        exceeded.groups,
        Some(ProfileGroups::Exceeded { limit: 3, .. })
    ));

    // Whole-table column profiles and quality stay identical to ungrouped.
    assert_eq!(
        serde_json::to_value(&exceeded.column_profiles).unwrap(),
        serde_json::to_value(&ungrouped.column_profiles).unwrap()
    );
    assert_eq!(exceeded.quality_score(), ungrouped.quality_score());

    // Verify zero held group states once exceeded in both engines.
    let options = AnalysisOptions::default()
        .with_group_by(Some("g".into()))
        .with_group_limit(Some(2));
    let mut collection = StreamingColumnCollection::from_options(&options);
    let headers = vec!["g".to_string(), "v".to_string()];
    collection.init_columns(&headers);
    collection.process_record(&headers, ["a".into(), "1".into()]);
    collection.process_record(&headers, ["b".into(), "2".into()]);
    assert_eq!(collection.groups_held_count(), 2);
    collection.process_record(&headers, ["c".into(), "3".into()]);
    assert_eq!(collection.groups_held_count(), 0);

    #[cfg(feature = "arrow")]
    {
        use dataprof::arrow::array::{Int64Array, RecordBatch, StringArray};
        use dataprof::arrow::datatypes::{DataType as ArrowType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowType::Utf8, false),
            Field::new("v", ArrowType::Int64, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c"])),
                Arc::new(Int64Array::from(vec![3])),
            ],
        )
        .unwrap();
        let mut analyzer =
            dataprof_parquet::RecordBatchAnalyzer::new().with_analysis_options(&options);
        analyzer.initialize_schema(&schema).unwrap();
        analyzer.process_batch(&b1).unwrap();
        assert_eq!(analyzer.groups_held_count(), 2);
        analyzer.process_batch(&b2).unwrap();
        assert_eq!(analyzer.groups_held_count(), 0);
    }

    // Invalid group_limit refused
    assert!(
        Profiler::new()
            .group_by("g")
            .group_limit(0)
            .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "c.csv")
            .is_err()
    );
    assert!(
        Profiler::new()
            .group_by("g")
            .group_limit(MAX_GROUP_LIMIT + 1)
            .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "c.csv")
            .is_err()
    );
}

#[test]
fn empty_all_null_missing_excluded_and_unsupported_keys() {
    // All-null key -> one group [null]
    let all_null = "g,v\n,1\nNULL,2\nNA,3\n";
    let report = Profiler::new()
        .group_by("g")
        .analyze_bytes(all_null.as_bytes().to_vec(), FileFormat::Csv, "nulls.csv")
        .unwrap();
    let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].key, [None]);
    assert_eq!(items[0].rows, 3);

    // Header-only CSV (schema declares key column, 0 rows) -> complete with empty items
    let header_only = "g,v\n";
    let report = Profiler::new()
        .group_by("g")
        .analyze_bytes(header_only.as_bytes().to_vec(), FileFormat::Csv, "h.csv")
        .unwrap();
    let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    assert!(items.is_empty());

    // Empty CSV (no header) -> refuses missing key column
    assert!(
        Profiler::new()
            .group_by("g")
            .analyze_bytes(Vec::new(), FileFormat::Csv, "empty.csv")
            .is_err()
    );

    // Missing key column
    let csv = "a,b\n1,2\n";
    let err = Profiler::new()
        .group_by("missing")
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "a.csv")
        .unwrap_err();
    assert!(err.to_string().contains("absent"), "{err}");

    // Excluded by columns projection
    let err = Profiler::new()
        .columns(vec!["a".into()])
        .group_by("b")
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "a.csv")
        .unwrap_err();
    assert!(err.to_string().contains("excluded"), "{err}");

    // Nested JSON object key -> refused
    let nested_json = r#"[{"g":{"x":1},"v":10},{"g":{"x":2},"v":20}]"#;
    let err = Profiler::new()
        .group_by("g")
        .analyze_bytes(
            nested_json.as_bytes().to_vec(),
            FileFormat::Json,
            "nested.json",
        )
        .unwrap_err();
    assert!(err.to_string().contains("unsupported"), "{err}");

    // Nested Arrow List key -> refused
    #[cfg(feature = "arrow")]
    {
        use dataprof::arrow::array::{Array, Int64Array, ListArray, RecordBatch};
        use dataprof::arrow::buffer::OffsetBuffer;
        use dataprof::arrow::datatypes::{DataType as ArrowType, Field, Schema};

        let item = Arc::new(Field::new("item", ArrowType::Int64, true));
        let list = ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(Int64Array::from(vec![1, 2])),
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("g", list.data_type().clone(), true),
            Field::new("v", ArrowType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(list), Arc::new(Int64Array::from(vec![10, 20]))],
        )
        .unwrap();
        let err = Profiler::new()
            .group_by("g")
            .analyze_batches(
                schema,
                [Ok::<_, dataprof::arrow::error::ArrowError>(batch)],
                "nested_arrow",
            )
            .unwrap_err();
        assert!(err.to_string().contains("unsupported"), "{err}");
    }
}

#[test]
fn typed_arrow_keys_dates_decimals_dictionaries_and_group_distinct_limit() {
    #[cfg(feature = "arrow")]
    {
        use dataprof::arrow::array::{
            Array, Date32Array, Decimal128Array, DictionaryArray, Int64Array, RecordBatch,
            StringArray,
        };
        use dataprof::arrow::datatypes::{DataType as ArrowType, Field, Int32Type, Schema};

        let dict: DictionaryArray<Int32Type> = vec![Some("EMEA"), Some("APAC"), None, Some("EMEA")]
            .into_iter()
            .collect();
        let dec = Decimal128Array::from(vec![Some(100), Some(100), Some(250), None])
            .with_precision_and_scale(6, 2)
            .unwrap();
        let dates = Date32Array::from(vec![Some(20_000), Some(20_000), Some(20_001), None]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("dict_k", dict.data_type().clone(), true),
            Field::new("dec_k", dec.data_type().clone(), true),
            Field::new("date_k", ArrowType::Date32, true),
            Field::new("v", ArrowType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(dict),
                Arc::new(dec),
                Arc::new(dates),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap();

        for (col, want_keys) in [
            (
                "dict_k",
                vec![Some("APAC".into()), Some("EMEA".into()), None],
            ),
            ("dec_k", vec![Some("1".into()), Some("2.5".into()), None]),
            (
                "date_k",
                vec![Some("2024-10-04".into()), Some("2024-10-05".into()), None],
            ),
        ] {
            let report = Profiler::new()
                .group_by(col)
                .analyze_batches(
                    schema.clone(),
                    [Ok::<_, dataprof::arrow::error::ArrowError>(batch.clone())],
                    col,
                )
                .unwrap();
            let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
                panic!("{col}: expected complete");
            };
            let got: Vec<Option<String>> = items.iter().map(|g| g.key[0].clone()).collect();
            assert_eq!(got, want_keys, "{col}");
        }

        // Distinct limit inside a group: exact up to 10,000, approximate past it;
        // unique_count_exact_limits overrides it.
        let n = (GROUP_EXACT_DISTINCT_LIMIT + 500) as i64;
        let big_schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowType::Utf8, false),
            Field::new("id", ArrowType::Int64, false),
        ]));
        let big_batch = RecordBatch::try_new(
            big_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["A"; n as usize])),
                Arc::new(Int64Array::from((0..n).collect::<Vec<_>>())),
            ],
        )
        .unwrap();

        let default_rep = Profiler::new()
            .group_by("g")
            .metric_packs(vec![MetricPack::Schema])
            .analyze_batches(
                big_schema.clone(),
                [Ok::<_, dataprof::arrow::error::ArrowError>(
                    big_batch.clone(),
                )],
                "big",
            )
            .unwrap();
        // Whole table stays exact (default 1M); group switches to approximate past 10,000.
        assert_eq!(
            default_rep.column_profiles[1].unique_count_is_approximate,
            Some(false)
        );
        let ProfileGroups::Complete { items, .. } = default_rep.groups.as_ref().unwrap() else {
            panic!("expected complete");
        };
        assert_eq!(
            items[0].column_profiles[1].unique_count_is_approximate,
            Some(true)
        );

        let mut exact_limits = BTreeMap::new();
        exact_limits.insert("id".to_string(), n as usize);
        let override_rep = Profiler::new()
            .group_by("g")
            .metric_packs(vec![MetricPack::Schema])
            .unique_count_exact_limits(exact_limits)
            .analyze_batches(
                big_schema,
                [Ok::<_, dataprof::arrow::error::ArrowError>(big_batch)],
                "big_exact",
            )
            .unwrap();
        let ProfileGroups::Complete { items, .. } = override_rep.groups.as_ref().unwrap() else {
            panic!("expected complete");
        };
        assert_eq!(
            items[0].column_profiles[1].unique_count_is_approximate,
            Some(false)
        );
        assert_eq!(items[0].column_profiles[1].unique_count, Some(n as usize));
    }
}

#[test]
fn partial_scans_sum_to_profiled_rows_and_withhold_fingerprints() {
    let mut csv = String::from("g,v\n");
    for i in 0..100 {
        csv.push_str(&format!("G{},{}\n", i % 5, i));
    }

    // MaxRows on CSV
    let capped = Profiler::new()
        .group_by("g")
        .stop_when(StopCondition::MaxRows(23))
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "cap.csv")
        .unwrap();
    assert_eq!(capped.execution.rows_processed, 23);
    assert!(!capped.execution.source_exhausted);
    let ProfileGroups::Complete { items, .. } = capped.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    let group_sum: usize = items.iter().map(|g| g.rows).sum();
    assert_eq!(group_sum, capped.execution.rows_processed);
    for item in items {
        for col in &item.column_profiles {
            assert!(
                col.fingerprint.is_none(),
                "partial scan must withhold group fingerprints"
            );
        }
    }

    // MaxBytes on CSV
    let byte_capped = Profiler::new()
        .group_by("g")
        .stop_when(StopCondition::MaxBytes(64))
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "bytes.csv")
        .unwrap();
    let ProfileGroups::Complete { items, .. } = byte_capped.groups.as_ref().unwrap() else {
        panic!("expected complete");
    };
    assert_eq!(
        items.iter().map(|g| g.rows).sum::<usize>(),
        byte_capped.execution.rows_processed
    );

    // Parquet spread sampling (max_rows < total rows)
    #[cfg(feature = "parquet")]
    {
        use dataprof::arrow::array::{Int64Array, RecordBatch, StringArray};
        use dataprof::arrow::datatypes::{DataType as ArrowType, Field, Schema};

        let schema = Arc::new(Schema::new(vec![
            Field::new("g", ArrowType::Utf8, false),
            Field::new("v", ArrowType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    (0..200).map(|i| format!("G{}", i % 4)).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from((0..200).collect::<Vec<_>>())),
            ],
        )
        .unwrap();
        let mut pq = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut pq, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let sampled = Profiler::new()
            .group_by("g")
            .stop_when(StopCondition::MaxRows(40))
            .analyze_bytes(pq, FileFormat::Parquet, "sampled.parquet")
            .unwrap();
        assert!(sampled.execution.sampling_applied);
        assert_eq!(sampled.execution.rows_processed, 40);
        let ProfileGroups::Complete { items, .. } = sampled.groups.as_ref().unwrap() else {
            panic!("expected complete");
        };
        assert_eq!(items.iter().map(|g| g.rows).sum::<usize>(), 40);
        assert!(
            items
                .iter()
                .all(|g| g.column_profiles.iter().all(|c| c.fingerprint.is_none()))
        );
    }
}

#[test]
fn partition_merges_and_row_order_invariance() {
    let headers = vec!["g".to_string(), "v".to_string()];
    let options = AnalysisOptions::default()
        .with_group_by(Some("g".into()))
        .with_group_limit(Some(4));

    let rows: Vec<[&str; 2]> = vec![
        ["A", "10"],
        ["B", "20"],
        ["A", "30"],
        ["C", "40"],
        ["", "50"],
        ["B", "60"],
    ];

    let mut single = StreamingColumnCollection::from_options(&options);
    single.init_columns(&headers);
    for r in &rows {
        single.process_record(&headers, [r[0].into(), r[1].into()]);
    }
    let single_groups = single.finish_with_options(&options).unwrap().groups;

    // Shuffled order gives identical groups
    let mut rev = StreamingColumnCollection::from_options(&options);
    rev.init_columns(&headers);
    for r in rows.iter().rev() {
        rev.process_record(&headers, [r[0].into(), r[1].into()]);
    }
    let rev_groups = rev.finish_with_options(&options).unwrap().groups;
    assert_eq!(
        serde_json::to_value(&single_groups).unwrap(),
        serde_json::to_value(&rev_groups).unwrap()
    );

    // Split across two partitions and merged gives identical groups
    let mut left = StreamingColumnCollection::from_options(&options);
    let mut right = StreamingColumnCollection::from_options(&options);
    left.init_columns(&headers);
    right.init_columns(&headers);
    for r in &rows[..3] {
        left.process_record(&headers, [r[0].into(), r[1].into()]);
    }
    for r in &rows[3..] {
        right.process_record(&headers, [r[0].into(), r[1].into()]);
    }
    left.merge(right);
    let merged_groups = left.finish_with_options(&options).unwrap().groups;
    assert_eq!(
        serde_json::to_value(&single_groups).unwrap(),
        serde_json::to_value(&merged_groups).unwrap()
    );

    // Merging with lower cap exceeds and never marks partial complete
    let wide_opts = AnalysisOptions::default()
        .with_group_by(Some("g".into()))
        .with_group_limit(Some(64));
    let narrow_opts = AnalysisOptions::default()
        .with_group_by(Some("g".into()))
        .with_group_limit(Some(2));
    let mut wide = StreamingColumnCollection::from_options(&wide_opts);
    let mut narrow = StreamingColumnCollection::from_options(&narrow_opts);
    wide.init_columns(&headers);
    narrow.init_columns(&headers);
    for k in ["A", "B", "C"] {
        wide.process_record(&headers, [k.into(), "1".into()]);
    }
    narrow.process_record(&headers, ["A".into(), "2".into()]);
    wide.merge(narrow);
    assert_eq!(wide.groups_held_count(), 0);
    let finished = wide.finish_with_options(&narrow_opts).unwrap();
    assert!(matches!(
        finished.groups,
        Some(ProfileGroups::Exceeded { limit: 2, .. })
    ));

    // Merging a grouped partition with an ungrouped partition that read rows drops groups
    let ungrouped_opts = AnalysisOptions::default();
    let mut grouped_part = StreamingColumnCollection::from_options(&options);
    let mut ungrouped_part = StreamingColumnCollection::from_options(&ungrouped_opts);
    grouped_part.init_columns(&headers);
    ungrouped_part.init_columns(&headers);
    grouped_part.process_record(&headers, ["A".into(), "1".into()]);
    ungrouped_part.process_record(&headers, ["B".into(), "2".into()]);
    grouped_part.merge(ungrouped_part);
    assert!(
        grouped_part
            .finish_with_options(&options)
            .unwrap()
            .groups
            .is_none()
    );
}

#[test]
fn sensitivity_withholding_and_report_schema_roundtrip() {
    let schema = committed_schema();
    let validator = jsonschema::draft202012::options().build(&schema).unwrap();

    // Email (including one address filling 95% of rows) and + phone withheld with and without patterns pack
    let mut email_csv = String::from("email,v\n");
    for _ in 0..95 {
        email_csv.push_str("alice@example.com,1\n");
    }
    for k in ["w", "x", "y", "z"] {
        email_csv.push_str(&format!("{k},2\n"));
    }
    let phone_csv = "phone,v\n+393331234567,1\n+393331234568,2\n+393331234569,3\n";
    let ok_csv = "region,email,v\nEMEA,alice@example.com,10\nAPAC,bob@example.org,20\n";

    for packs in [None, Some(vec![MetricPack::Schema])] {
        let mk = || {
            let p = Profiler::new();
            match &packs {
                Some(ps) => p.metric_packs(ps.clone()),
                None => p,
            }
        };
        let email_rep = mk()
            .group_by("email")
            .analyze_bytes(email_csv.as_bytes().to_vec(), FileFormat::Csv, "e.csv")
            .unwrap();
        assert!(matches!(
            email_rep.groups,
            Some(ProfileGroups::Withheld { ref reason, .. }) if reason == "Email"
        ));

        let phone_rep = mk()
            .group_by("phone")
            .analyze_bytes(phone_csv.as_bytes().to_vec(), FileFormat::Csv, "p.csv")
            .unwrap();
        assert!(matches!(
            phone_rep.groups,
            Some(ProfileGroups::Withheld { ref reason, .. }) if reason == "Phone (IT)"
        ));

        // Grouping by non-sensitive region with value_counts on email inside groups:
        // groups are complete, and email's value_counts inside every group is withheld.
        let nested_vc = mk()
            .group_by("region")
            .value_counts_columns(["email"])
            .analyze_bytes(ok_csv.as_bytes().to_vec(), FileFormat::Csv, "ok.csv")
            .unwrap();
        let ProfileGroups::Complete { items, .. } = nested_vc.groups.as_ref().unwrap() else {
            panic!("expected complete");
        };
        for item in items {
            let email_col = item
                .column_profiles
                .iter()
                .find(|c| c.name == "email")
                .unwrap();
            assert_eq!(
                email_col.value_counts.as_ref().map(|vc| vc.state_name()),
                Some("withheld")
            );
        }
    }

    // Round-trip canonical JSON & flat summary for all 3 states + validate against committed schema
    let complete_rep = Profiler::new()
        .group_by("region")
        .analyze_bytes(ok_csv.as_bytes().to_vec(), FileFormat::Csv, "ok.csv")
        .unwrap();
    let exceeded_rep = Profiler::new()
        .group_by("region")
        .group_limit(1)
        .analyze_bytes(ok_csv.as_bytes().to_vec(), FileFormat::Csv, "ex.csv")
        .unwrap();
    let withheld_rep = Profiler::new()
        .group_by("email")
        .analyze_bytes(email_csv.as_bytes().to_vec(), FileFormat::Csv, "wh.csv")
        .unwrap();

    for (label, rep) in [
        ("complete", complete_rep),
        ("exceeded", exceeded_rep),
        ("withheld", withheld_rep),
    ] {
        let canonical = rep.to_json().unwrap();
        let canonical_val: Value = serde_json::from_str(&canonical).unwrap();
        assert!(
            validator.is_valid(&canonical_val),
            "{label} canonical failed schema: {:?}",
            validator
                .iter_errors(&canonical_val)
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
        );
        let reloaded: ProfileReport = serde_json::from_str(&canonical).unwrap();
        assert_eq!(reloaded.to_json().unwrap(), canonical, "{label}");

        let summary = rep.summary_json().unwrap();
        let summary_val: Value = serde_json::from_str(&summary).unwrap();
        assert!(
            validator.is_valid(&summary_val),
            "{label} summary failed schema: {:?}",
            validator
                .iter_errors(&summary_val)
                .map(|e| e.to_string())
                .collect::<Vec<_>>()
        );
        let flat = FlatSummary::from_json(&summary).unwrap();
        assert!(flat.groups.is_some(), "{label}: flat summary lost groups");
    }

    // Explicit "groups": null is rejected in canonical and flat decoders and schema
    let mut bad_canonical = serde_json::to_value(
        Profiler::new()
            .analyze_bytes(ok_csv.as_bytes().to_vec(), FileFormat::Csv, "ok.csv")
            .unwrap(),
    )
    .unwrap();
    bad_canonical["groups"] = Value::Null;
    assert!(!validator.is_valid(&bad_canonical));
    assert!(serde_json::from_value::<ProfileReport>(bad_canonical).is_err());

    let mut bad_summary: Value = serde_json::from_str(
        &Profiler::new()
            .analyze_bytes(ok_csv.as_bytes().to_vec(), FileFormat::Csv, "ok.csv")
            .unwrap()
            .summary_json()
            .unwrap(),
    )
    .unwrap();
    bad_summary["groups"] = Value::Null;
    assert!(!validator.is_valid(&bad_summary));
    assert!(FlatSummary::from_json(&bad_summary.to_string()).is_err());
}

/// The JSON and text rows have their own per-group accumulators, so the limit
/// needs its own guard there: the Arrow case above does not reach them.
#[test]
fn a_group_with_every_kind_of_column_reloads() {
    // The date counts are keyed by number, which a buffered enum cannot read.
    let csv = "g,d,t,n,b,s\na,2026-01-02,2026-01-02 10:00:00,1.5,true,x\n\
               b,2026-02-03,2026-02-03 11:00:00,2.5,false,y\n";
    let report = Profiler::new()
        .group_by("g")
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "kinds.csv")
        .unwrap();
    let saved = report.to_json().unwrap();
    let reloaded: ProfileReport = serde_json::from_str(&saved).unwrap();
    assert_eq!(reloaded.to_json().unwrap(), saved);
    let flat = FlatSummary::from_json(&report.summary_json().unwrap()).unwrap();
    assert!(flat.groups.is_some());

    // A state without the fields it needs is still refused.
    for (state, field) in [("complete", "items"), ("withheld", "reason")] {
        let block = json!({"state": state, "columns": ["g"], "limit": 64});
        let error = serde_json::from_value::<ProfileGroups>(block).unwrap_err();
        assert!(error.to_string().contains(field), "{state}: {error}");
    }
}

#[test]
fn the_group_distinct_limit_applies_to_json_rows() {
    let n = GROUP_EXACT_DISTINCT_LIMIT + 1;
    let rows: String = (0..n)
        .map(|id| format!("{{\"g\":\"A\",\"id\":{id}}}\n"))
        .collect();
    let file = temp_file(".jsonl", rows);
    let is_approximate = |limits: BTreeMap<String, usize>| {
        let report = Profiler::new()
            .group_by("g")
            .unique_count_exact_limits(limits)
            .analyze_file(file.path())
            .unwrap();
        let flag = |columns: &[dataprof::ColumnProfile]| {
            columns
                .iter()
                .find(|column| column.name == "id")
                .unwrap()
                .unique_count_is_approximate
        };
        let ProfileGroups::Complete { items, .. } = report.groups.as_ref().unwrap() else {
            panic!("expected complete");
        };
        (
            flag(&report.column_profiles),
            flag(&items[0].column_profiles),
        )
    };
    assert_eq!(is_approximate(BTreeMap::new()), (Some(false), Some(true)));
    assert_eq!(
        is_approximate(BTreeMap::from([("id".to_string(), n)])),
        (Some(false), Some(false))
    );
}

fn partition(options: &AnalysisOptions, rows: &[[&str; 2]]) -> StreamingColumnCollection {
    let headers = vec!["g".to_string(), "v".to_string()];
    let mut part = StreamingColumnCollection::from_options(options);
    part.init_columns(&headers);
    for row in rows {
        part.process_record(&headers, [row[0].into(), row[1].into()]);
    }
    part
}

#[test]
fn a_fresh_accumulator_adopts_the_groups_of_the_first_partition() {
    let options = AnalysisOptions::default().with_group_by(Some("g".into()));
    let rows = [["A", "1"], ["B", "2"], ["A", "3"]];
    let single = partition(&options, &rows)
        .finish_with_options(&options)
        .unwrap()
        .groups;
    assert!(single.is_some());

    let mut reduced = StreamingColumnCollection::new();
    reduced.merge(partition(&options, &rows[..1]));
    reduced.merge(partition(&options, &rows[1..]));
    let reduced = reduced.finish_with_options(&options).unwrap().groups;
    assert_eq!(
        serde_json::to_value(&single).unwrap(),
        serde_json::to_value(&reduced).unwrap()
    );
}

#[test]
fn an_adopted_group_takes_the_receivers_value_counts_limit() {
    let with_limit = |limit: usize| {
        AnalysisOptions::default()
            .with_group_by(Some("g".into()))
            .with_value_counts(BTreeMap::from([("v".to_string(), limit)]))
    };
    let narrow = with_limit(2);
    let mut left = partition(&narrow, &[["A", "x"]]);
    // Key B is new to the receiver, so no group merge happens for it.
    left.merge(partition(
        &with_limit(64),
        &[["B", "x"], ["B", "y"], ["B", "z"]],
    ));
    let groups = left.finish_with_options(&narrow).unwrap().groups;
    let Some(ProfileGroups::Complete { items, .. }) = groups else {
        panic!("expected complete");
    };
    let counts = serde_json::to_value(&items[1].column_profiles[1].value_counts).unwrap();
    assert_eq!(items[1].key, [Some("B".to_string())]);
    assert_eq!(counts, json!({"state": "exceeded", "limit": 2}));
}
