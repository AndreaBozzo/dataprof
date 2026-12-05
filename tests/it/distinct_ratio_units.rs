//! Distinct-value ratios (`uniqueness_ratio` and `high_cardinality_warning`)
//! divide a column's distinct count by its non-null values (#1050).
//!
//! Both used to divide by every row, nulls included, so a nullable column whose
//! non-null values were all distinct read below 1.0 and stopped raising the
//! high-cardinality warning. A column with no non-null values has no ratio
//! (`None`) and raises no warning.
//!
//! `python/tests/test_distinct_ratio_units.py` is the Python twin.

use std::collections::BTreeMap;
use std::io::{Cursor, Write};

use dataprof::{
    AnalysisOptions, CheckStatus, CsvParserConfig, DistinctRatioUnits, EngineType,
    JsonParserConfig, ProfileReport, Profiler, QualityDimension, QualityPolicy, ReportDelta,
    ReportSide, analyze_csv_file_with_options, analyze_csv_from_reader_with_options,
    analyze_json_from_reader_with_options, analyze_structure,
};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

const ROWS: usize = 200;

/// A table with `note` (the column under test) and `bucket` (`row % 10`, which
/// repeats and raises no high-cardinality warning of its own).
struct Case {
    name: &'static str,
    note: fn(usize) -> Option<String>,
    expected_ratio: Option<f64>,
    expected_warning: bool,
}

const CASES: [Case; 7] = [
    Case {
        name: "issue 0 nulls",
        note: |row| Some(format!("n{row}")),
        expected_ratio: Some(1.0),
        expected_warning: true,
    },
    Case {
        name: "issue 100 nulls",
        note: |row| (row >= 100).then(|| format!("n{row}")),
        expected_ratio: Some(1.0),
        expected_warning: true,
    },
    Case {
        name: "all nulls",
        note: |_| None,
        expected_ratio: None,
        expected_warning: false,
    },
    Case {
        name: "repeats among non-null",
        note: |row| (row >= 100).then(|| format!("n{}", row % 50)),
        expected_ratio: Some(0.5),
        expected_warning: false,
    },
    Case {
        name: "threshold edge at 95%",
        note: |row| (row >= 100).then(|| format!("n{}", (row - 100).min(94))),
        expected_ratio: Some(0.95),
        expected_warning: false,
    },
    Case {
        name: "threshold edge just below 95%",
        note: |row| (row >= 100).then(|| format!("n{}", (row - 100).min(93))),
        expected_ratio: Some(0.94),
        expected_warning: false,
    },
    Case {
        name: "threshold edge just above 95%",
        note: |row| (row >= 100).then(|| format!("n{}", (row - 100).min(95))),
        expected_ratio: Some(0.96),
        expected_warning: true,
    },
];

fn fixture(suffix: &str, body: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(body.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn csv_text(case: &Case) -> String {
    let mut out = String::from("note,bucket\n");
    for row in 0..ROWS {
        let note = (case.note)(row).unwrap_or_default();
        out.push_str(&format!("{note},{}\n", row % 10));
    }
    out
}

fn json_records(case: &Case) -> Vec<String> {
    (0..ROWS)
        .map(|row| json!({"note": (case.note)(row), "bucket": row % 10}).to_string())
        .collect()
}

#[cfg(feature = "parquet")]
fn parquet_bytes(case: &Case) -> Vec<u8> {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let schema = Arc::new(Schema::new(vec![
        Field::new("note", DataType::Utf8, true),
        Field::new("bucket", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                (0..ROWS).map(case.note).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                (0..ROWS).map(|row| (row % 10) as i64).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();

    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buffer
}

#[cfg(feature = "parquet")]
fn parquet_fixture(case: &Case) -> NamedTempFile {
    let bytes = parquet_bytes(case);
    let mut file = NamedTempFile::with_suffix(".parquet").unwrap();
    file.write_all(&bytes).unwrap();
    file.flush().unwrap();
    file
}

#[cfg(feature = "sqlite")]
fn sqlite_report(case: &Case, limits: &BTreeMap<String, usize>) -> ProfileReport {
    use sqlx::sqlite::SqlitePoolOptions;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("distinct_ratio.db");
        std::fs::File::create(&db_path).unwrap();
        let conn_str = format!("sqlite://{}", db_path.display());

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&conn_str)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE notes (note TEXT, bucket INTEGER)")
            .execute(&pool)
            .await
            .unwrap();
        for row in 0..ROWS {
            sqlx::query("INSERT INTO notes (note, bucket) VALUES (?, ?)")
                .bind((case.note)(row))
                .bind((row % 10) as i64)
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;

        let config = dataprof::DatabaseConfig {
            connection_string: conn_str,
            load_credentials_from_env: false,
            ..Default::default()
        };
        Profiler::new()
            .database(config)
            .unique_count_exact_limits(limits.clone())
            .analyze_query("SELECT note, bucket FROM notes")
            .await
            .unwrap()
    })
}

fn reports(case: &Case, limits: &BTreeMap<String, usize>) -> Vec<(String, ProfileReport)> {
    let csv = csv_text(case);
    let csv_file = fixture(".csv", &csv);
    let records = json_records(case);
    let json_text = format!("[{}]", records.join(","));
    let jsonl_text = records.join("\n") + "\n";
    let json_file = fixture(".json", &json_text);
    let jsonl_file = fixture(".jsonl", &jsonl_text);

    let options = AnalysisOptions::default().with_unique_count_exact_limits(limits.clone());
    let profiler = || Profiler::new().unique_count_exact_limits(limits.clone());

    let mut out = vec![
        (
            "csv_standard".into(),
            analyze_csv_file_with_options(csv_file.path(), &CsvParserConfig::default(), &options)
                .unwrap(),
        ),
        (
            "csv_auto".into(),
            profiler()
                .engine(EngineType::Auto)
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "csv_incremental".into(),
            profiler()
                .engine(EngineType::Incremental)
                .analyze_file(csv_file.path())
                .unwrap(),
        ),
        (
            "json".into(),
            profiler().analyze_file(json_file.path()).unwrap(),
        ),
        (
            "jsonl".into(),
            profiler().analyze_file(jsonl_file.path()).unwrap(),
        ),
    ];

    #[cfg(feature = "arrow")]
    out.push((
        "csv_columnar".into(),
        profiler()
            .engine(EngineType::Columnar)
            .analyze_file(csv_file.path())
            .unwrap(),
    ));

    #[cfg(feature = "parquet")]
    {
        let pq_file = parquet_fixture(case);
        out.push((
            "parquet_file".into(),
            profiler().analyze_file(pq_file.path()).unwrap(),
        ));
        let pq_bytes = parquet_bytes(case);
        out.push((
            "parquet_bytes".into(),
            dataprof::analyze_parquet_bytes_with_options(
                pq_bytes.into(),
                "notes.parquet",
                &dataprof::ParquetConfig::default(),
                &options,
            )
            .unwrap(),
        ));
    }

    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        out.push((
            "async_file".into(),
            rt.block_on(profiler().profile_file(csv_file.path()))
                .unwrap(),
        ));
        for (label, format, payload) in [
            ("async_csv", FileFormat::Csv, csv),
            ("async_json", FileFormat::Json, json_text),
            ("async_jsonl", FileFormat::Jsonl, jsonl_text),
        ] {
            let source = BytesSource::new(
                bytes::Bytes::from(payload),
                AsyncSourceInfo::new(label, format),
            );
            out.push((
                label.into(),
                rt.block_on(profiler().profile_stream(source)).unwrap(),
            ));
        }
    }

    #[cfg(feature = "sqlite")]
    out.push(("sqlite".into(), sqlite_report(case, limits)));

    out
}

fn approx_eq(observed: Option<f64>, expected: Option<f64>, tol: f64) -> bool {
    match (observed, expected) {
        (None, None) => true,
        (Some(a), Some(b)) => (a - b).abs() <= tol,
        _ => false,
    }
}

#[test]
fn distinct_value_ratios_count_over_non_null_values_on_every_route() {
    let no_limits = BTreeMap::new();
    let mut wrong = Vec::new();

    for case in &CASES {
        for (route, report) in reports(case, &no_limits) {
            let note = report
                .column_profiles
                .iter()
                .find(|c| c.name == "note")
                .unwrap_or_else(|| panic!("[{route}] {}: missing note column", case.name));
            let direct_ratio = note.uniqueness_ratio();
            if !approx_eq(direct_ratio, case.expected_ratio, 1e-12) {
                wrong.push(format!(
                    "[{route}] {}: ColumnProfile::uniqueness_ratio={direct_ratio:?}, want {:?}",
                    case.name, case.expected_ratio
                ));
            }

            let warning = report
                .quality
                .as_ref()
                .map(|q| q.metrics.high_cardinality_warning());
            if warning != Some(case.expected_warning) {
                wrong.push(format!(
                    "[{route}] {}: high_cardinality_warning={warning:?}, want Some({})",
                    case.name, case.expected_warning
                ));
            }

            let canonical = serde_json::to_value(&report).unwrap();
            if canonical["quality"]["metrics"]["uniqueness"]["high_cardinality_warning"]
                != case.expected_warning
            {
                wrong.push(format!(
                    "[{route}] {}: canonical high_cardinality_warning={}",
                    case.name,
                    canonical["quality"]["metrics"]["uniqueness"]["high_cardinality_warning"]
                ));
            }
            if canonical["metric_semantics"]["distinct_ratio_units"] != "non_null_values" {
                wrong.push(format!(
                    "[{route}] {}: canonical metric_semantics.distinct_ratio_units={}",
                    case.name, canonical["metric_semantics"]["distinct_ratio_units"]
                ));
            }

            let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
            let summary_note = summary["columns"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["name"] == "note")
                .unwrap();
            let summary_ratio = summary_note["uniqueness_ratio"].as_f64();
            if !approx_eq(summary_ratio, case.expected_ratio, 5e-5) {
                wrong.push(format!(
                    "[{route}] {}: summary uniqueness_ratio={summary_ratio:?}, want {:?}",
                    case.name, case.expected_ratio
                ));
            }
            if summary["quality"]["uniqueness"]["high_cardinality_warning"] != case.expected_warning
            {
                wrong.push(format!(
                    "[{route}] {}: summary high_cardinality_warning={}",
                    case.name, summary["quality"]["uniqueness"]["high_cardinality_warning"]
                ));
            }
            if summary["metric_semantics"]["distinct_ratio_units"] != "non_null_values" {
                wrong.push(format!(
                    "[{route}] {}: summary metric_semantics.distinct_ratio_units={}",
                    case.name, summary["metric_semantics"]["distinct_ratio_units"]
                ));
            }
        }

        // Low-level reader entry points (`analyze_csv_from_reader_with_options`
        // and `analyze_json_from_reader_with_options`).
        let csv = csv_text(case);
        let records = json_records(case);
        let jsonl_text = records.join("\n") + "\n";
        let (csv_reader_cols, _, _, _) = analyze_csv_from_reader_with_options(
            Cursor::new(csv.as_bytes()),
            &CsvParserConfig::default(),
            &AnalysisOptions::default(),
        )
        .unwrap();
        let (json_reader_cols, _, _, _, _) = analyze_json_from_reader_with_options(
            Cursor::new(jsonl_text.as_bytes()),
            &JsonParserConfig::default(),
            &AnalysisOptions::default(),
        )
        .unwrap();
        for (route, cols) in [
            ("csv_reader", csv_reader_cols),
            ("json_reader", json_reader_cols),
        ] {
            let note = cols.iter().find(|c| c.name == "note").unwrap();
            if !approx_eq(note.uniqueness_ratio(), case.expected_ratio, 1e-12) {
                wrong.push(format!(
                    "[{route}] {}: ColumnProfile::uniqueness_ratio={:?}, want {:?}",
                    case.name,
                    note.uniqueness_ratio(),
                    case.expected_ratio
                ));
            }
        }

        // `analyze_structure` computes `uniqueness_ratio` on CSV, JSON and JSONL.
        let csv_file = fixture(".csv", &csv);
        let json_file = fixture(".json", &format!("[{}]", records.join(",")));
        let jsonl_file = fixture(".jsonl", &jsonl_text);
        for (route, file) in [
            ("structure_csv", csv_file),
            ("structure_json", json_file),
            ("structure_jsonl", jsonl_file),
        ] {
            let structure = analyze_structure(file.path(), None).unwrap();
            let note = structure.columns.iter().find(|c| c.name == "note").unwrap();
            if !approx_eq(note.uniqueness_ratio, case.expected_ratio, 1e-12) {
                wrong.push(format!(
                    "[{route}] {}: StructureColumnSummary.uniqueness_ratio={:?}, want {:?}",
                    case.name, note.uniqueness_ratio, case.expected_ratio
                ));
            }
        }

        #[cfg(feature = "parquet")]
        {
            let pq_file = parquet_fixture(case);
            let structure = analyze_structure(pq_file.path(), None).unwrap();
            let note = structure.columns.iter().find(|c| c.name == "note").unwrap();
            if note.unique_count.is_some() || note.uniqueness_ratio.is_some() {
                wrong.push(format!(
                    "[structure_parquet] {}: expected None distinct stats, got count={:?} ratio={:?}",
                    case.name, note.unique_count, note.uniqueness_ratio
                ));
            }
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn estimated_distinct_counts_use_non_null_denominator_on_every_route() {
    // 100 distinct non-null values and 100 nulls; exact limit of 50 forces the
    // distinct estimator to spill to its HLL sketch on every route.
    let case = &CASES[1];
    let limits = BTreeMap::from([("note".to_string(), 50)]);
    let mut wrong = Vec::new();

    for (route, report) in reports(case, &limits) {
        let note = report
            .column_profiles
            .iter()
            .find(|c| c.name == "note")
            .unwrap();
        if note.unique_count_is_approximate != Some(true) {
            wrong.push(format!(
                "[{route}]: expected approximate unique_count, got {:?}",
                note.unique_count_is_approximate
            ));
            continue;
        }
        let unique = note.unique_count.expect("estimated unique_count present");
        let non_null = note.total_count - note.null_count;
        if non_null != 100 {
            wrong.push(format!("[{route}]: expected 100 non-nulls, got {non_null}"));
            continue;
        }
        let expected_ratio = unique as f64 / non_null as f64;
        if !approx_eq(note.uniqueness_ratio(), Some(expected_ratio), 1e-12) {
            wrong.push(format!(
                "[{route}]: ratio {:?} != estimated {expected_ratio}",
                note.uniqueness_ratio()
            ));
        }
        // Under the old row denominator this would be <= 0.50 and never warn.
        let expected_warning = expected_ratio > 0.95;
        if !expected_warning {
            wrong.push(format!(
                "[{route}]: HLL estimate {unique}/{non_null} unexpectedly <= 0.95"
            ));
        }
        let warning = report
            .quality
            .as_ref()
            .map(|q| q.metrics.high_cardinality_warning());
        if warning != Some(expected_warning) {
            wrong.push(format!(
                "[{route}]: high_cardinality_warning={warning:?}, want Some({expected_warning})"
            ));
        }
        let summary: Value = serde_json::from_str(&report.summary_json().unwrap()).unwrap();
        let summary_note = summary["columns"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "note")
            .unwrap();
        if !approx_eq(
            summary_note["uniqueness_ratio"].as_f64(),
            Some(expected_ratio),
            5e-5,
        ) {
            wrong.push(format!(
                "[{route}]: summary ratio {:?} != estimated {expected_ratio}",
                summary_note["uniqueness_ratio"]
            ));
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn baseline_without_distinct_ratio_units_in_both_report_forms() {
    let csv = csv_text(&CASES[1]);
    let csv_file = fixture(".csv", &csv);
    let current = Profiler::new().analyze_file(csv_file.path()).unwrap();
    assert_eq!(
        current
            .metric_semantics
            .as_ref()
            .and_then(|s| s.distinct_ratio_units),
        Some(DistinctRatioUnits::NonNullValues)
    );

    // 1. Saved canonical report without `distinct_ratio_units`.
    let mut legacy_canonical = serde_json::to_value(&current).unwrap();
    assert_eq!(
        legacy_canonical["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("distinct_ratio_units"),
        Some(json!("non_null_values"))
    );
    let legacy_report: ProfileReport = serde_json::from_value(legacy_canonical).unwrap();
    assert_eq!(
        legacy_report
            .metric_semantics
            .as_ref()
            .and_then(|s| s.distinct_ratio_units),
        None
    );

    // 2. Flat summary JSON without `distinct_ratio_units`.
    let mut legacy_summary: Value = serde_json::from_str(&current.summary_json().unwrap()).unwrap();
    assert_eq!(
        legacy_summary["metric_semantics"]
            .as_object_mut()
            .unwrap()
            .remove("distinct_ratio_units"),
        Some(json!("non_null_values"))
    );
    let legacy_summary_side = ReportSide::from_summary_json(&legacy_summary.to_string()).unwrap();

    let policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0);

    let mut wrong = Vec::new();
    for (form, baseline_side) in [
        ("canonical", ReportSide::from_report(&legacy_report)),
        ("summary", legacy_summary_side),
    ] {
        // `ReportDelta` marks `metric_semantics.comparable` unknown (`None`)
        // when one side omits `distinct_ratio_units`.
        let delta = ReportDelta::between_sides(&baseline_side, &ReportSide::from_report(&current));
        if delta.metric_semantics.comparable.is_some() {
            wrong.push(format!(
                "[{form}]: expected comparable=None, got {:?}",
                delta.metric_semantics.comparable
            ));
        }

        // Neither `uniqueness_ratio` nor `high_cardinality_warning` feeds a
        // quality score, so the gate over identical data passes rather than
        // failing.
        let gate = policy.evaluate_against(&current, &baseline_side).unwrap();
        for check in &gate.checks {
            if check.status != CheckStatus::Passed {
                wrong.push(format!(
                    "[{form}]: check {} {:?} unexpected status {:?}: {}",
                    check.code, check.dimension, check.status, check.message
                ));
            }
        }
    }

    // Both sides recording `distinct_ratio_units` compare as `Some(true)`.
    let current_summary_side =
        ReportSide::from_summary_json(&current.summary_json().unwrap()).unwrap();
    for (form, side) in [
        ("canonical", ReportSide::from_report(&current)),
        ("summary", current_summary_side),
    ] {
        let delta = ReportDelta::between_sides(&side, &ReportSide::from_report(&current));
        if delta.metric_semantics.comparable != Some(true) {
            wrong.push(format!(
                "[{form}]: expected comparable=Some(true) with matching definition, got {:?}",
                delta.metric_semantics.comparable
            ));
        }
    }

    // Malformed `distinct_ratio_units` values fail to decode in both forms.
    for bad in [json!("rows"), Value::Null] {
        let mut bad_canonical = serde_json::to_value(&current).unwrap();
        bad_canonical["metric_semantics"]["distinct_ratio_units"] = bad.clone();
        if serde_json::from_value::<ProfileReport>(bad_canonical).is_ok() {
            wrong.push(format!("canonical accepted malformed {bad}"));
        }
        let mut bad_summary: Value =
            serde_json::from_str(&current.summary_json().unwrap()).unwrap();
        bad_summary["metric_semantics"]["distinct_ratio_units"] = bad.clone();
        if ReportSide::from_summary_json(&bad_summary.to_string()).is_ok() {
            wrong.push(format!("summary accepted malformed {bad}"));
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
