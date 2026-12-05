//! Composite keys read two spellings of one binary float as one key (#1497).
//!
//! `0.1` and `0.10000000000000001` are the same `f64`, and `ColumnFingerprint`
//! already normalized `%.17g` spellings while `CompositeKeyTracker` called
//! `encode_text` directly. Declared exact decimals keep their distinct digits,
//! and zero-padded codes like `01` stay distinct from `1`.
//!
//! `python/tests/test_composite_key_float_spelling.py` is the Python twin and
//! adds Arrow tables, Arrow streams, pandas, polars, Python dicts/records and
//! the `dataprof.check --unique-key` CLI.

use std::io::Write as _;

use dataprof::{
    AnalysisOptions, CompositeKeySummary, EngineType, ProfileReport, Profiler, QualityPolicy,
    Verdict, analyze_csv_file_with_options, analyze_csv_from_reader_with_options,
    analyze_json_from_reader_with_options,
};
use tempfile::NamedTempFile;

fn groups() -> Vec<Vec<String>> {
    vec![vec!["v".into(), "k".into()], vec!["v".into()]]
}

fn file(suffix: &str, contents: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(contents).unwrap();
    file.flush().unwrap();
    file
}

fn csv_text(rows: &[(&str, &str)]) -> String {
    let mut out = String::from("v,k\n");
    for (v, k) in rows {
        out.push_str(v);
        out.push(',');
        out.push_str(k);
        out.push('\n');
    }
    out
}

fn json_text(rows: &[(&str, &str)], numeric_v: bool) -> (String, String) {
    let objects: Vec<String> = rows
        .iter()
        .map(|(v, k)| {
            if numeric_v {
                format!(r#"{{"v":{v},"k":"{k}"}}"#)
            } else {
                format!(r#"{{"v":"{v}","k":"{k}"}}"#)
            }
        })
        .collect();
    (format!("[{}]", objects.join(",")), objects.join("\n"))
}

#[cfg(any(feature = "async-streaming", feature = "sqlite"))]
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

struct Expected {
    distinct: usize,
    repeated: usize,
    sample_pair: Option<&'static [&'static str]>,
    verdict: Verdict,
}

fn check_summary(
    route: &str,
    case: &str,
    summary: &CompositeKeySummary,
    expected_distinct: usize,
    expected_repeated: usize,
    expected_sample: Option<&[&str]>,
    wrong: &mut Vec<String>,
) {
    let got = (summary.distinct_keys, summary.repeated_rows);
    if got != (expected_distinct, expected_repeated) {
        wrong.push(format!(
            "{route} [{case}] {:?}: expected (distinct={expected_distinct}, repeated={expected_repeated}), got {got:?}",
            summary.columns
        ));
    }
    if let Some(sample) = expected_sample {
        let want: Vec<Vec<Option<String>>> = vec![
            sample
                .iter()
                .map(|cell| Some((*cell).to_string()))
                .collect(),
        ];
        if summary.sample_repeated_keys != want {
            wrong.push(format!(
                "{route} [{case}] {:?} samples: expected {want:?}, got {:?}",
                summary.columns, summary.sample_repeated_keys
            ));
        }
    }
}

fn check_report(
    route: &str,
    case: &str,
    report: &ProfileReport,
    expected: &Expected,
    wrong: &mut Vec<String>,
) {
    let Some(summaries) = report.composite_keys.as_deref() else {
        wrong.push(format!("{route} [{case}]: missing composite_keys"));
        return;
    };
    if summaries.len() != 2 {
        wrong.push(format!(
            "{route} [{case}]: expected 2 key groups, got {}",
            summaries.len()
        ));
        return;
    }
    for summary in summaries {
        let sample = if summary.columns == ["v", "k"] {
            expected.sample_pair
        } else {
            expected.sample_pair.map(|pair| &pair[..1])
        };
        check_summary(
            route,
            case,
            summary,
            expected.distinct,
            expected.repeated,
            sample,
            wrong,
        );
    }
    let policy = QualityPolicy::new().unique_keys(groups());
    let verdict = policy.evaluate(report).unwrap().verdict;
    if verdict != expected.verdict {
        wrong.push(format!(
            "{route} [{case}]: expected verdict {:?}, got {verdict:?}",
            expected.verdict
        ));
    }
}

#[test]
fn float_spellings_agree_across_every_route() {
    struct Case {
        label: &'static str,
        rows: &'static [(&'static str, &'static str)],
        /// Whether `v` can be written as an unquoted JSON number.
        json_numeric: bool,
        /// Optional f64 values for a typed Parquet Float64 column.
        float_values: Option<&'static [f64]>,
        distinct: usize,
        repeated: usize,
        sample: Option<&'static [&'static str]>,
        verdict: Verdict,
    }

    let cases = [
        Case {
            label: "0.1 vs 0.10000000000000001",
            rows: &[("0.1", "x"), ("0.10000000000000001", "x")],
            json_numeric: true,
            float_values: Some(&[0.1, 0.1]),
            distinct: 1,
            repeated: 1,
            sample: Some(&["0.1", "x"]),
            verdict: Verdict::Fail,
        },
        Case {
            label: "0.10000000000000001 before 0.1",
            rows: &[("0.10000000000000001", "x"), ("0.1", "x")],
            json_numeric: true,
            float_values: Some(&[0.1, 0.1]),
            distinct: 1,
            repeated: 1,
            sample: Some(&["0.1", "x"]),
            verdict: Verdict::Fail,
        },
        Case {
            label: "integer before float spellings",
            rows: &[("1", "a"), ("0.1", "x"), ("0.10000000000000001", "x")],
            json_numeric: true,
            float_values: Some(&[1.0, 0.1, 0.1]),
            distinct: 2,
            repeated: 1,
            sample: Some(&["0.1", "x"]),
            verdict: Verdict::Fail,
        },
        Case {
            label: "-0.0 vs 0.0",
            rows: &[("-0.0", "x"), ("0.0", "x")],
            json_numeric: true,
            float_values: Some(&[-0.0, 0.0]),
            distinct: 1,
            repeated: 1,
            sample: Some(&["0", "x"]),
            verdict: Verdict::Fail,
        },
        Case {
            label: "1e1 vs 10.0",
            rows: &[("1e1", "x"), ("10.0", "x")],
            json_numeric: true,
            float_values: Some(&[10.0, 10.0]),
            distinct: 1,
            repeated: 1,
            sample: Some(&["10", "x"]),
            verdict: Verdict::Fail,
        },
        Case {
            label: "subnormal 5e-324 padded",
            rows: &[("5e-324", "x"), ("4.9406564584124654e-324", "x")],
            json_numeric: true,
            float_values: Some(&[5e-324, 5e-324]),
            distinct: 1,
            repeated: 1,
            sample: None,
            verdict: Verdict::Fail,
        },
        Case {
            label: "1 vs 01 text digit code",
            rows: &[("1", "x"), ("01", "x")],
            json_numeric: false,
            float_values: None,
            distinct: 2,
            repeated: 0,
            sample: None,
            verdict: Verdict::Pass,
        },
    ];

    let options = AnalysisOptions::default().with_unique_keys(groups());
    let profiler = || Profiler::new().unique_keys(groups());
    let mut wrong = Vec::new();

    for case in cases {
        let csv = csv_text(case.rows);
        let (json, jsonl) = json_text(case.rows, case.json_numeric);
        let csv_file = file(".csv", csv.as_bytes());
        let json_file = file(".json", json.as_bytes());
        let jsonl_file = file(".jsonl", jsonl.as_bytes());

        let mut reports: Vec<(&str, Result<ProfileReport, dataprof::DataProfilerError>)> = vec![
            (
                "CSV standard",
                analyze_csv_file_with_options(csv_file.path(), &Default::default(), &options),
            ),
            ("CSV auto", profiler().analyze_file(csv_file.path())),
            (
                "CSV incremental",
                profiler()
                    .engine(EngineType::Incremental)
                    .analyze_file(csv_file.path()),
            ),
            ("JSON file", profiler().analyze_file(json_file.path())),
            ("JSONL file", profiler().analyze_file(jsonl_file.path())),
        ];

        #[cfg(feature = "arrow")]
        reports.push((
            "CSV columnar",
            profiler()
                .engine(EngineType::Columnar)
                .analyze_file(csv_file.path()),
        ));

        // Direct reader routes (CSV bytes, JSON bytes).
        let (_, csv_collection, ..) =
            analyze_csv_from_reader_with_options(csv.as_bytes(), &Default::default(), &options)
                .unwrap();
        let csv_summaries = csv_collection.composite_key_summaries().unwrap();
        for summary in &csv_summaries {
            let sample = if summary.columns == ["v", "k"] {
                case.sample
            } else {
                case.sample.map(|pair| &pair[..1])
            };
            check_summary(
                "CSV reader",
                case.label,
                summary,
                case.distinct,
                case.repeated,
                sample,
                &mut wrong,
            );
        }
        let (_, json_collection, ..) =
            analyze_json_from_reader_with_options(json.as_bytes(), &Default::default(), &options)
                .unwrap();
        let json_summaries = json_collection.composite_key_summaries().unwrap();
        for summary in &json_summaries {
            let sample = if summary.columns == ["v", "k"] {
                case.sample
            } else {
                case.sample.map(|pair| &pair[..1])
            };
            check_summary(
                "JSON reader",
                case.label,
                summary,
                case.distinct,
                case.repeated,
                sample,
                &mut wrong,
            );
        }

        #[cfg(feature = "parquet")]
        {
            use std::sync::Arc;

            use arrow::{
                array::{ArrayRef, Float64Array, StringArray},
                record_batch::RecordBatch,
            };
            use parquet::arrow::ArrowWriter;

            let write_parquet = |batch: &RecordBatch| -> Vec<u8> {
                let mut bytes = Vec::new();
                let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
                writer.write(batch).unwrap();
                writer.close().unwrap();
                bytes
            };

            let k_arr = Arc::new(StringArray::from_iter_values(
                case.rows.iter().map(|(_, k)| *k),
            )) as ArrayRef;
            let v_str = Arc::new(StringArray::from_iter_values(
                case.rows.iter().map(|(v, _)| *v),
            )) as ArrayRef;
            let str_batch =
                RecordBatch::try_from_iter([("v", v_str), ("k", k_arr.clone())]).unwrap();
            let str_bytes = write_parquet(&str_batch);
            let str_file = file(".parquet", &str_bytes);
            reports.push((
                "Parquet string file",
                profiler().analyze_file(str_file.path()),
            ));
            reports.push((
                "Parquet string bytes",
                dataprof_parquet::analyze_parquet_bytes_with_options(
                    str_bytes.into(),
                    "string.parquet",
                    &Default::default(),
                    &options,
                ),
            ));

            if let Some(floats) = case.float_values {
                let v_f64 = Arc::new(Float64Array::from(floats.to_vec())) as ArrayRef;
                let f64_batch = RecordBatch::try_from_iter([("v", v_f64), ("k", k_arr)]).unwrap();
                let f64_bytes = write_parquet(&f64_batch);
                let f64_file = file(".parquet", &f64_bytes);
                reports.push((
                    "Parquet float64 file",
                    profiler().analyze_file(f64_file.path()),
                ));
                reports.push((
                    "Parquet float64 bytes",
                    dataprof_parquet::analyze_parquet_bytes_with_options(
                        f64_bytes.into(),
                        "float.parquet",
                        &Default::default(),
                        &options,
                    ),
                ));
            }
        }

        #[cfg(feature = "async-streaming")]
        {
            use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};

            let rt = runtime();
            reports.push((
                "async CSV file",
                rt.block_on(profiler().profile_file(csv_file.path())),
            ));
            for (route, format, contents) in [
                ("async CSV bytes", FileFormat::Csv, csv.clone()),
                ("async JSON bytes", FileFormat::Json, json.clone()),
                ("async JSONL bytes", FileFormat::Jsonl, jsonl.clone()),
            ] {
                let source = BytesSource::new(
                    bytes::Bytes::from(contents),
                    AsyncSourceInfo::new(route, format),
                );
                reports.push((route, rt.block_on(profiler().profile_stream(source))));
            }
        }

        #[cfg(feature = "sqlite")]
        {
            use sqlx::sqlite::SqlitePoolOptions;

            let db = file(".sqlite", b"");
            let path = db.path().display().to_string();
            let rt = runtime();
            rt.block_on(async {
                let pool = SqlitePoolOptions::new()
                    .max_connections(1)
                    .connect(&format!("sqlite://{path}"))
                    .await
                    .unwrap();
                sqlx::query("CREATE TABLE float_keys (v TEXT, k TEXT)")
                    .execute(&pool)
                    .await
                    .unwrap();
                for (v, k) in case.rows {
                    sqlx::query("INSERT INTO float_keys VALUES (?, ?)")
                        .bind(*v)
                        .bind(*k)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                pool.close().await;
            });
            let db_profiler = profiler().database(dataprof::DatabaseConfig {
                connection_string: path,
                load_credentials_from_env: false,
                ..Default::default()
            });
            reports.push((
                "SQLite",
                rt.block_on(db_profiler.analyze_query("SELECT v, k FROM float_keys")),
            ));
        }

        let expected = Expected {
            distinct: case.distinct,
            repeated: case.repeated,
            sample_pair: case.sample,
            verdict: case.verdict,
        };
        for (route, result) in reports {
            match result {
                Ok(report) => check_report(route, case.label, &report, &expected, &mut wrong),
                Err(error) => wrong.push(format!("{route} [{}]: {error}", case.label)),
            }
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn integer_column_with_rare_zero_padded_token_keeps_1_and_01_distinct() {
    // 150 numeric rows with one `01` (< 1% digit-code threshold), so the
    // column infers as Integer while `01` still stays distinct from `1`.
    let mut csv = String::from("v,k\n1,x\n01,x\n");
    for i in 2..150 {
        csv.push_str(&format!("{i},x\n"));
    }
    let csv_file = file(".csv", csv.as_bytes());
    let report = Profiler::new()
        .unique_keys(groups())
        .analyze_file(csv_file.path())
        .unwrap();
    let v_col = report
        .column_profiles
        .iter()
        .find(|col| col.name == "v")
        .unwrap();
    assert_eq!(v_col.data_type, dataprof::DataType::Integer);
    let summary = &report.composite_keys.as_ref().unwrap()[0];
    assert_eq!((summary.distinct_keys, summary.repeated_rows), (150, 0));
    let verdict = QualityPolicy::new()
        .unique_keys(groups())
        .evaluate(&report)
        .unwrap()
        .verdict;
    assert_eq!(verdict, Verdict::Pass);
}

#[cfg(feature = "parquet")]
#[test]
fn declared_decimal_keys_keep_distinct_digits_and_fold_equal_scale_zeros() {
    use std::sync::Arc;

    use arrow::{
        array::{ArrayRef, Decimal128Array, StringArray},
        record_batch::RecordBatch,
    };
    use parquet::arrow::ArrowWriter;

    let write_and_profile = |values: Vec<i128>, precision: u8, scale: i8| -> ProfileReport {
        let v = Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(precision, scale)
                .unwrap(),
        ) as ArrayRef;
        let k = Arc::new(StringArray::from(vec!["x", "x"])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("v", v), ("k", k)]).unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let parquet_file = file(".parquet", &bytes);
        Profiler::new()
            .unique_keys(groups())
            .analyze_file(parquet_file.path())
            .unwrap()
    };

    let mut wrong = Vec::new();
    // 0.1 vs 0.10000000000000001 in Decimal128(18, 17): distinct digits stay distinct.
    let distinct_report = write_and_profile(
        vec![100_000_000_000_000_000_i128, 100_000_000_000_000_001],
        18,
        17,
    );
    check_report(
        "Parquet Decimal128(18,17)",
        "0.1 vs 0.10000000000000001",
        &distinct_report,
        &Expected {
            distinct: 2,
            repeated: 0,
            sample_pair: None,
            verdict: Verdict::Pass,
        },
        &mut wrong,
    );

    // 0.10 vs 0.1 in Decimal128(5, 2): mathematically equal -> one key.
    let equal_report = write_and_profile(vec![10, 10], 5, 2);
    check_report(
        "Parquet Decimal128(5,2)",
        "0.10 vs 0.1",
        &equal_report,
        &Expected {
            distinct: 1,
            repeated: 1,
            sample_pair: Some(&["0.1", "x"]),
            verdict: Verdict::Fail,
        },
        &mut wrong,
    );

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
