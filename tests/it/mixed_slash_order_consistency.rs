//! Mixed slash-date order fails consistency (#1451).
//!
//! When a column holds both forced day-first (`13/02/2026`) and forced
//! month-first (`02/13/2026`) slash dates, `DateTimeStats::slash_date_order`
//! discloses `"mixed"`. Forced values contradicting the column's majority
//! forced order (ties broken in favor of day-first, so month-first values
//! fail) now fail inside `mixed_date_formats` on every route, with identical
//! serialized numbers. Ambiguous values (`03/04/2026`) never fail, values
//! already failing as a minority date format are never counted twice, and
//! `invalid_dates` stays for values that parse under no order.
//!
//! `python/tests/test_mixed_slash_order_consistency.py` is the Python twin.

use std::collections::HashMap;
use std::io::{Cursor, Write};

use dataprof::{
    CheckStatus, ColumnStats, ContributionCoverage, ContributionRuleValue, CsvParserConfig,
    EngineType, IsoQualityConfig, MetricsCalculator, NotEvaluated, ProfileReport, Profiler,
    QualityContribution, QualityDimension, QualityPolicy, ReportDelta, ReportSide,
    SlashDateConsistency, SlashDateOrder, analyze_column, analyze_csv_file,
    analyze_csv_from_reader,
};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

const COL: &str = "d";

/// The issue #1451 example: 9 forced day-first and 1 forced month-first.
fn example_values() -> Vec<String> {
    let mut values = vec!["13/02/2026".to_string(); 9];
    values.push("02/13/2026".to_string());
    values
}

fn text_fixture(suffix: &str, body: &str) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    write!(file, "{body}").unwrap();
    file.flush().unwrap();
    file
}

fn csv_text(values: &[String]) -> String {
    format!("{COL}\n{}\n", values.join("\n"))
}

#[cfg(feature = "parquet")]
fn parquet_bytes_for(values: &[String]) -> Vec<u8> {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let schema = Arc::new(Schema::new(vec![Field::new(COL, DataType::Utf8, false)]));
    let array: ArrayRef = Arc::new(StringArray::from(values.to_vec()));
    let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buffer
}

#[cfg(feature = "parquet")]
fn parquet_fixture(values: &[String]) -> NamedTempFile {
    let bytes = parquet_bytes_for(values);
    let mut file = NamedTempFile::with_suffix(".parquet").unwrap();
    file.write_all(&bytes).unwrap();
    file.flush().unwrap();
    file
}

#[cfg(feature = "parquet")]
fn record_batch_report(values: &[String]) -> ProfileReport {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof::{DataSource, ExecutionMetadata};
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_runtime::ReportAssembler;

    let schema = Arc::new(Schema::new(vec![Field::new(COL, DataType::Utf8, false)]));
    // Split into two batches so batch merging is exercised as well.
    let mid = values.len() / 2;
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer.initialize_schema(schema.as_ref()).unwrap();
    for slice in [&values[..mid], &values[mid..]] {
        let array: ArrayRef = Arc::new(StringArray::from(slice.to_vec()));
        let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();
        analyzer.process_batch(&batch).unwrap();
    }
    let columns = analyzer.to_profiles(false, false, None);
    let sample = analyzer.create_sample_columns();
    let execution = ExecutionMetadata::new(values.len(), 1, 0);
    ReportAssembler::new(
        DataSource::DataFrame {
            name: "record_batches".to_string(),
            source_library: dataprof::DataFrameLibrary::Custom("arrow-rs".to_string()),
            row_count: values.len(),
            column_count: 1,
            memory_bytes: None,
            columns_declared: Some(true),
        },
        execution,
    )
    .columns(columns)
    .with_quality_data(sample)
    .with_lexical_tallies(analyzer.lexical_tallies())
    .with_timeliness_tallies(analyzer.timeliness_tallies())
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .build()
}

#[cfg(feature = "sqlite")]
fn sqlite_report(values: &[String]) -> ProfileReport {
    use dataprof::DatabaseConfig;
    use sqlx::sqlite::SqlitePoolOptions;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("slash_consistency.db");
        std::fs::File::create(&db_path).unwrap();
        let db_str = db_path.display().to_string();

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{db_str}"))
            .await
            .unwrap();
        sqlx::query("CREATE TABLE t (d TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        for value in values {
            sqlx::query("INSERT INTO t (d) VALUES (?)")
                .bind(value)
                .execute(&pool)
                .await
                .unwrap();
        }
        pool.close().await;

        Profiler::new()
            .database(DatabaseConfig {
                connection_string: db_str,
                load_credentials_from_env: false,
                ..Default::default()
            })
            .analyze_query(&format!("SELECT {COL} FROM t"))
            .await
            .unwrap()
    })
}

fn all_route_reports(values: &[String]) -> Vec<(String, ProfileReport)> {
    let csv_body = csv_text(values);
    let csv_file = text_fixture(".csv", &csv_body);

    let (reader_profiles, reader_stats, reader_rows, _) = analyze_csv_from_reader(
        Cursor::new(csv_body.as_bytes()),
        &CsvParserConfig::default(),
    )
    .expect("csv_bytes_reader");
    let reader_report = dataprof_runtime::ReportAssembler::new(
        dataprof::DataSource::Bytes {
            name: "inline.csv".to_string(),
            format: dataprof::FileFormat::Csv,
            size_bytes: csv_body.len() as u64,
            csv_metadata: None,
        },
        dataprof::ExecutionMetadata::new(reader_rows, reader_profiles.len(), 0),
    )
    .columns(reader_profiles)
    .with_quality_data(dataprof_runtime::profile_builder::quality_check_samples(
        &reader_stats,
    ))
    .with_lexical_tallies(reader_stats.lexical_tallies())
    .with_timeliness_tallies(reader_stats.timeliness_tallies())
    .build();

    let mut reports = vec![
        (
            "csv_standard".to_string(),
            analyze_csv_file(csv_file.path(), &CsvParserConfig::default()).expect("csv_standard"),
        ),
        ("csv_bytes_reader".to_string(), reader_report),
    ];

    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .analyze_file(csv_file.path())
            .unwrap_or_else(|e| panic!("[{engine:?}] {e}"));
        reports.push((format!("csv_{engine:?}"), report));
    }

    let records: Vec<String> = values
        .iter()
        .map(|v| serde_json::json!({ COL: v }).to_string())
        .collect();
    let json_file = text_fixture(".json", &format!("[{}]", records.join(",")));
    let jsonl_file = text_fixture(".jsonl", &(records.join("\n") + "\n"));
    for (label, file) in [("json", &json_file), ("jsonl", &jsonl_file)] {
        let report = Profiler::new()
            .analyze_file(file.path())
            .unwrap_or_else(|e| panic!("[{label}] {e}"));
        reports.push((label.to_string(), report));
    }

    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let async_file = rt
            .block_on(Profiler::new().profile_file(csv_file.path()))
            .expect("async_file");
        reports.push(("async_csv_file".to_string(), async_file));

        let source = BytesSource::new(
            bytes::Bytes::from(csv_body.into_bytes()),
            AsyncSourceInfo::new("inline.csv", FileFormat::Csv),
        );
        let async_bytes = rt
            .block_on(Profiler::new().profile_stream(source))
            .expect("async_bytes");
        reports.push(("async_csv_bytes".to_string(), async_bytes));
    }

    #[cfg(feature = "parquet")]
    {
        let pq_file = parquet_fixture(values);
        reports.push((
            "parquet_file".to_string(),
            Profiler::new()
                .analyze_file(pq_file.path())
                .expect("parquet_file"),
        ));
        reports.push((
            "parquet_bytes".to_string(),
            dataprof::analyze_parquet_bytes(
                parquet_bytes_for(values).into(),
                "inline.parquet",
                &dataprof::ParquetConfig::default(),
                None,
                &dataprof::SemanticHints::default(),
            )
            .expect("parquet_bytes"),
        ));
        reports.push(("record_batches".to_string(), record_batch_report(values)));
    }

    #[cfg(feature = "sqlite")]
    {
        reports.push(("sqlite".to_string(), sqlite_report(values)));
    }

    reports
}

fn find_contribution<'a>(
    contributions: &'a [QualityContribution],
    component: &str,
) -> Option<&'a QualityContribution> {
    contributions
        .iter()
        .find(|c| c.component == component && c.column.as_deref() == Some(COL))
}

fn profile_csv(values: &[String]) -> ProfileReport {
    let file = text_fixture(".csv", &csv_text(values));
    Profiler::new().analyze_file(file.path()).unwrap()
}

#[test]
fn example_column_fails_1_of_10_on_every_route() {
    let values = example_values();
    let reports = all_route_reports(&values);
    let mut wrong = Vec::new();
    let mut baseline_consistency_json: Option<(String, Value)> = None;

    for (label, report) in &reports {
        let col = report
            .column_profiles
            .iter()
            .find(|c| c.name == COL)
            .unwrap_or_else(|| panic!("[{label}] missing column {COL}"));
        let order = match &col.stats {
            ColumnStats::DateTime(stats) => stats.slash_date_order,
            other => {
                wrong.push(format!("[{label}] expected DateTime stats, got {other:?}"));
                None
            }
        };
        if order != Some(SlashDateOrder::Mixed) {
            wrong.push(format!(
                "[{label}] slash_date_order={order:?}, expected Some(Mixed)"
            ));
        }

        let semantics = report
            .metric_semantics
            .as_ref()
            .and_then(|s| s.slash_date_consistency);
        if semantics != Some(SlashDateConsistency::MajorityOrder) {
            wrong.push(format!(
                "[{label}] metric_semantics.slash_date_consistency={semantics:?}"
            ));
        }

        let Some(quality) = report.quality.as_ref() else {
            wrong.push(format!("[{label}] missing quality assessment"));
            continue;
        };
        let score = quality.scores().dimension_scores["consistency"];
        if score != Some(90.0) {
            wrong.push(format!(
                "[{label}] consistency score={score:?}, expected Some(90.0)"
            ));
        }
        let consistency = quality
            .metrics
            .consistency
            .as_ref()
            .expect("consistency metrics");
        if (consistency.format_violations, consistency.values_checked) != (1, 10) {
            wrong.push(format!(
                "[{label}] format_violations={} of {}, expected 1 of 10",
                consistency.format_violations, consistency.values_checked
            ));
        }

        let contribs = consistency.contributions.as_deref().unwrap_or(&[]);
        match find_contribution(contribs, "mixed_date_formats") {
            Some(c) => {
                let expected_rule = std::collections::BTreeMap::from([
                    (
                        "dominant_format".to_string(),
                        ContributionRuleValue::Text("DD/MM/YYYY".to_string()),
                    ),
                    (
                        "dominant_slash_order".to_string(),
                        ContributionRuleValue::Text("day_first".to_string()),
                    ),
                ]);
                if (c.checked, c.failing, c.scored, c.coverage)
                    != (10, 1, true, ContributionCoverage::Complete)
                    || c.rule != expected_rule
                {
                    wrong.push(format!(
                        "[{label}] mixed_date_formats={c:?}, expected 1/10 complete rule={expected_rule:?}"
                    ));
                }
            }
            None => wrong.push(format!("[{label}] missing mixed_date_formats contribution")),
        }

        match find_contribution(contribs, "invalid_dates") {
            Some(c) if (c.checked, c.failing) == (10, 0) => {}
            other => wrong.push(format!(
                "[{label}] invalid_dates={other:?}, expected 0 of 10"
            )),
        }

        // Serialized numbers must be identical across every route.
        let doc = serde_json::to_value(report).unwrap();
        let projected = json!({
            "slash_date_order": doc["column_profiles"][0]["stats"]["DateTime"]["slash_date_order"],
            "consistency_score": doc["quality"]["scores"]["dimension_scores"]["consistency"],
            "consistency_metrics": doc["quality"]["metrics"]["consistency"],
            "slash_date_consistency": doc["metric_semantics"]["slash_date_consistency"],
        });
        match &baseline_consistency_json {
            None => baseline_consistency_json = Some((label.clone(), projected)),
            Some((first, expected)) if &projected != expected => wrong.push(format!(
                "[{label}] serialized consistency disagreed with [{first}]: {projected} != {expected}"
            )),
            Some(_) => {}
        }
    }

    // Direct retained-value fallback (without LexicalTally) must match too.
    let profile = analyze_column(COL, &values);
    let data = HashMap::from([(COL.to_string(), values.clone())]);
    let retained = MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
        .calculate_comprehensive_metrics(&data, &[profile], Some(&[QualityDimension::Consistency]))
        .unwrap();
    let retained_c = retained.consistency.as_ref().unwrap();
    if (retained_c.format_violations, retained_c.values_checked) != (1, 10)
        || retained.consistency_score() != Some(90.0)
    {
        wrong.push(format!(
            "[retained_values] format_violations={} of {}, score={:?}",
            retained_c.format_violations,
            retained_c.values_checked,
            retained.consistency_score()
        ));
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn majority_tie_ambiguous_and_order_independence() {
    struct Case<'a> {
        label: &'a str,
        raw: &'a [&'a str],
        failing: usize,
        checked: usize,
        score: f64,
        format: &'a str,
        order: &'a str,
    }
    let cases = [
        Case {
            label: "month_first majority with ambiguous",
            raw: &[
                "02/13/2026",
                "02/14/2026",
                "02/15/2026",
                "02/16/2026",
                "02/17/2026",
                "02/18/2026",
                "02/19/2026",
                "13/02/2026",
                "14/02/2026",
                "03/04/2026",
            ],
            failing: 2,
            checked: 10,
            score: 80.0,
            format: "MM/DD/YYYY",
            order: "month_first",
        },
        Case {
            label: "equal forced counts: month_first fails",
            raw: &[
                "13/02/2026",
                "14/02/2026",
                "15/02/2026",
                "16/02/2026",
                "17/02/2026",
                "02/13/2026",
                "02/14/2026",
                "02/15/2026",
                "02/16/2026",
                "02/17/2026",
            ],
            failing: 5,
            checked: 10,
            score: 50.0,
            format: "DD/MM/YYYY",
            order: "day_first",
        },
        Case {
            label: "equal forced counts with ambiguous: only month_first fails",
            raw: &[
                "02/13/2026",
                "03/04/2026",
                "13/02/2026",
                "05/06/2026",
                "02/14/2026",
                "07/08/2026",
                "14/02/2026",
                "09/10/2026",
                "02/15/2026",
                "15/02/2026",
            ],
            failing: 3,
            checked: 10,
            score: 70.0,
            format: "DD/MM/YYYY",
            order: "day_first",
        },
        Case {
            label: "reversed issue example",
            raw: &[
                "02/13/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
                "13/02/2026",
            ],
            failing: 1,
            checked: 10,
            score: 90.0,
            format: "DD/MM/YYYY",
            order: "day_first",
        },
        Case {
            label: "interleaved month_first majority",
            raw: &[
                "13/02/2026",
                "02/13/2026",
                "03/04/2026",
                "02/14/2026",
                "14/02/2026",
                "02/15/2026",
                "02/16/2026",
                "02/17/2026",
                "02/18/2026",
                "02/19/2026",
            ],
            failing: 2,
            checked: 10,
            score: 80.0,
            format: "MM/DD/YYYY",
            order: "month_first",
        },
    ];

    let mut wrong = Vec::new();
    for Case {
        label,
        raw,
        failing: exp_failing,
        checked: exp_checked,
        score: exp_score,
        format: exp_format,
        order: exp_order,
    } in cases
    {
        let values: Vec<String> = raw.iter().map(|s| (*s).to_string()).collect();
        let report = profile_csv(&values);
        let quality = report.quality.as_ref().unwrap();
        let score = quality.scores().dimension_scores["consistency"];
        let c = quality.metrics.consistency.as_ref().unwrap();
        let mdf = find_contribution(c.contributions.as_deref().unwrap(), "mixed_date_formats");
        if score != Some(exp_score) || c.format_violations != exp_failing {
            wrong.push(format!(
                "[{label}] score={score:?} (exp {exp_score}), violations={} (exp {exp_failing})",
                c.format_violations
            ));
        }
        match mdf {
            Some(entry) => {
                if (entry.checked, entry.failing) != (exp_checked, exp_failing)
                    || entry.rule.get("dominant_format")
                        != Some(&ContributionRuleValue::Text(exp_format.to_string()))
                    || entry.rule.get("dominant_slash_order")
                        != Some(&ContributionRuleValue::Text(exp_order.to_string()))
                {
                    wrong.push(format!(
                        "[{label}] entry={entry:?}, expected {exp_failing}/{exp_checked} format={exp_format} order={exp_order}"
                    ));
                }
            }
            None => wrong.push(format!("[{label}] missing mixed_date_formats")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn ambiguous_only_and_single_forced_order_count_zero() {
    let cases: [(&str, Vec<&str>, SlashDateOrder, &str); 3] = [
        (
            "ambiguous only",
            vec!["03/04/2026", "05/06/2026", "01/02/2026", "11/12/2026"],
            SlashDateOrder::AssumedDayFirst,
            "DD/MM/YYYY",
        ),
        (
            "day_first with ambiguous",
            vec!["13/02/2026", "25/02/2026", "03/04/2026", "05/06/2026"],
            SlashDateOrder::DayFirst,
            "DD/MM/YYYY",
        ),
        (
            "month_first with ambiguous",
            vec!["02/13/2026", "02/25/2026", "03/04/2026", "05/06/2026"],
            SlashDateOrder::MonthFirst,
            "MM/DD/YYYY",
        ),
    ];

    let mut wrong = Vec::new();
    for (label, raw, exp_order, exp_format) in cases {
        let values: Vec<String> = raw.into_iter().map(String::from).collect();
        let report = profile_csv(&values);
        let ColumnStats::DateTime(stats) = &report.column_profiles[0].stats else {
            wrong.push(format!("[{label}] not DateTime"));
            continue;
        };
        if stats.slash_date_order != Some(exp_order) {
            wrong.push(format!(
                "[{label}] slash_date_order={:?}, exp {exp_order:?}",
                stats.slash_date_order
            ));
        }
        let quality = report.quality.as_ref().unwrap();
        let score = quality.scores().dimension_scores["consistency"];
        let c = quality.metrics.consistency.as_ref().unwrap();
        let mdf = find_contribution(c.contributions.as_deref().unwrap(), "mixed_date_formats");
        if score != Some(100.0) || c.format_violations != 0 {
            wrong.push(format!(
                "[{label}] score={score:?}, format_violations={}",
                c.format_violations
            ));
        }
        match mdf {
            Some(entry) => {
                if entry.failing != 0
                    || entry.rule.get("dominant_format")
                        != Some(&ContributionRuleValue::Text(exp_format.to_string()))
                    || entry.rule.contains_key("dominant_slash_order")
                {
                    wrong.push(format!("[{label}] unexpected entry={entry:?}"));
                }
            }
            None => wrong.push(format!("[{label}] missing mixed_date_formats")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn no_double_counting_with_other_formats_and_invalid_dates() {
    let mut wrong = Vec::new();

    // 1. ISO dominant (7) + mixed slash minority (2 day-first + 1 month-first):
    //    all 3 slash dates fail once as minority format, NEVER 4.
    let iso_dominant: Vec<String> = [
        "2026-02-01",
        "2026-02-02",
        "2026-02-03",
        "2026-02-04",
        "2026-02-05",
        "2026-02-06",
        "2026-02-07",
        "13/02/2026",
        "14/02/2026",
        "02/13/2026",
    ]
    .map(String::from)
    .to_vec();
    let r1 = profile_csv(&iso_dominant);
    let c1 = r1
        .quality
        .as_ref()
        .unwrap()
        .metrics
        .consistency
        .as_ref()
        .unwrap();
    let m1 = find_contribution(c1.contributions.as_deref().unwrap(), "mixed_date_formats").unwrap();
    if (m1.checked, m1.failing, c1.format_violations) != (10, 3, 3)
        || m1.rule.get("dominant_format")
            != Some(&ContributionRuleValue::Text("YYYY-MM-DD".to_string()))
        || m1.rule.contains_key("dominant_slash_order")
    {
        wrong.push(format!(
            "[iso_dominant] m1={m1:?}, format_violations={}",
            c1.format_violations
        ));
    }

    // 2. Slash dominant (6 day-first + 2 month-first) + ISO minority (2):
    //    2 ISO + 2 month-first = 4 failing of 10.
    let slash_dominant: Vec<String> = [
        "13/02/2026",
        "14/02/2026",
        "15/02/2026",
        "16/02/2026",
        "17/02/2026",
        "18/02/2026",
        "02/13/2026",
        "02/14/2026",
        "2026-02-01",
        "2026-02-02",
    ]
    .map(String::from)
    .to_vec();
    let r2 = profile_csv(&slash_dominant);
    let c2 = r2
        .quality
        .as_ref()
        .unwrap()
        .metrics
        .consistency
        .as_ref()
        .unwrap();
    let m2 = find_contribution(c2.contributions.as_deref().unwrap(), "mixed_date_formats").unwrap();
    if (m2.checked, m2.failing, c2.format_violations) != (10, 4, 4)
        || m2.rule.get("dominant_slash_order")
            != Some(&ContributionRuleValue::Text("day_first".to_string()))
    {
        wrong.push(format!(
            "[slash_dominant] m2={m2:?}, format_violations={}",
            c2.format_violations
        ));
    }

    // 3. Crossover: 5 ISO, 4 day-first slash, 3 month-first slash.
    //    ISO has 5 conforming vs 4 conforming day-first slash -> ISO wins, 7 fail.
    let crossover: Vec<String> = [
        "2026-02-01",
        "2026-02-02",
        "2026-02-03",
        "2026-02-04",
        "2026-02-05",
        "13/02/2026",
        "14/02/2026",
        "15/02/2026",
        "16/02/2026",
        "02/13/2026",
        "02/14/2026",
        "02/15/2026",
    ]
    .map(String::from)
    .to_vec();
    let r3 = profile_csv(&crossover);
    let c3 = r3
        .quality
        .as_ref()
        .unwrap()
        .metrics
        .consistency
        .as_ref()
        .unwrap();
    let m3 = find_contribution(c3.contributions.as_deref().unwrap(), "mixed_date_formats").unwrap();
    if (m3.checked, m3.failing, c3.format_violations) != (12, 7, 7)
        || m3.rule.get("dominant_format")
            != Some(&ContributionRuleValue::Text("YYYY-MM-DD".to_string()))
    {
        wrong.push(format!(
            "[crossover] m3={m3:?}, format_violations={}",
            c3.format_violations
        ));
    }

    // 4. Invalid date alongside mixed slash: invalid_dates counts only the
    //    unparseable date; mixed_date_formats counts only the contradicting slash date.
    let with_invalid: Vec<String> = [
        "13/02/2026",
        "14/02/2026",
        "15/02/2026",
        "16/02/2026",
        "17/02/2026",
        "18/02/2026",
        "19/02/2026",
        "20/02/2026",
        "02/13/2026",
        "99/99/2026",
    ]
    .map(String::from)
    .to_vec();
    let r4 = profile_csv(&with_invalid);
    let q4 = r4.quality.as_ref().unwrap();
    let c4 = q4.metrics.consistency.as_ref().unwrap();
    let m4 = find_contribution(c4.contributions.as_deref().unwrap(), "mixed_date_formats").unwrap();
    let inv4 = find_contribution(c4.contributions.as_deref().unwrap(), "invalid_dates").unwrap();
    if (m4.checked, m4.failing) != (10, 1)
        || (inv4.checked, inv4.failing) != (10, 1)
        || c4.format_violations != 2
        || q4.scores().dimension_scores["consistency"] != Some(80.0)
    {
        wrong.push(format!(
            "[with_invalid] m4={m4:?}, inv4={inv4:?}, violations={}, score={:?}",
            c4.format_violations,
            q4.scores().dimension_scores["consistency"]
        ));
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn neighbouring_slash_forms_and_beyond_sample_boundary() {
    let mut wrong = Vec::new();

    // Slash datetimes with seconds (recognized by the order resolver).
    let mut slash_dt = vec!["13/02/2026 10:30:00".to_string(); 9];
    slash_dt.push("02/13/2026 10:30:00".to_string());
    let r_dt = profile_csv(&slash_dt);
    let q_dt = r_dt.quality.as_ref().unwrap();
    let c_dt = q_dt.metrics.consistency.as_ref().unwrap();
    let m_dt = find_contribution(c_dt.contributions.as_deref().unwrap(), "mixed_date_formats");
    if q_dt.scores().dimension_scores["consistency"] != Some(90.0)
        || c_dt.format_violations != 1
        || m_dt.is_none_or(|e| {
            (e.checked, e.failing) != (10, 1)
                || e.rule.get("dominant_slash_order")
                    != Some(&ContributionRuleValue::Text("day_first".to_string()))
        })
    {
        wrong.push(format!(
            "[slash_datetime] score={:?}, violations={}, entry={m_dt:?}",
            q_dt.scores().dimension_scores["consistency"],
            c_dt.format_violations
        ));
    }

    // Single-digit month/day slash dates (recognized by the order resolver).
    let mut single_digit = vec!["13/2/2026".to_string(); 9];
    single_digit.push("2/13/2026".to_string());
    let r_sd = profile_csv(&single_digit);
    let q_sd = r_sd.quality.as_ref().unwrap();
    let c_sd = q_sd.metrics.consistency.as_ref().unwrap();
    let m_sd = find_contribution(c_sd.contributions.as_deref().unwrap(), "mixed_date_formats");
    if c_sd.format_violations != 1 || m_sd.is_none_or(|e| (e.checked, e.failing) != (10, 1)) {
        wrong.push(format!(
            "[single_digit_slash] violations={}, entry={m_sd:?}",
            c_sd.format_violations
        ));
    }

    // Codes whose last field is no four-digit year are not dates.
    for (label, values) in [
        ("codes", ["13/2/5", "2/13/7", "14/3/9", "3/15/2"]),
        (
            "three_digits",
            ["13/2/500", "2/13/700", "14/3/900", "3/15/200"],
        ),
        (
            "two_digit_years",
            ["13/02/26", "02/13/26", "14/03/26", "03/15/26"],
        ),
    ] {
        let values: Vec<String> = values.iter().map(ToString::to_string).collect();
        let report = profile_csv(&values);
        let quality = report.quality.as_ref().unwrap();
        let score = quality.scores().dimension_scores["consistency"];
        if score != Some(100.0) {
            wrong.push(format!("[{label}] score={score:?}"));
        }
        // The retained-value fallback shares the count.
        let profile = analyze_column(COL, &values);
        let data = HashMap::from([(COL.to_string(), values)]);
        let retained =
            MetricsCalculator::for_retained_values(IsoQualityConfig::default(), None, None)
                .calculate_comprehensive_metrics(
                    &data,
                    &[profile],
                    Some(&[QualityDimension::Consistency]),
                )
                .unwrap();
        let failing = retained.consistency.map(|c| c.format_violations);
        if failing != Some(0) {
            wrong.push(format!("[{label} retained] failing={failing:?}"));
        }
    }

    // Beyond reservoir sample boundary (10,000 rows): 11,990 day-first then 10
    // month-first at the tail must be counted exactly on streaming/incremental/columnar.
    let mut large = vec!["13/02/2026".to_string(); 11_990];
    large.extend(std::iter::repeat_n("02/13/2026".to_string(), 10));
    let csv_file = text_fixture(".csv", &csv_text(&large));
    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .analyze_file(csv_file.path())
            .unwrap();
        let quality = report.quality.as_ref().unwrap();
        let c = quality.metrics.consistency.as_ref().unwrap();
        let m = find_contribution(c.contributions.as_deref().unwrap(), "mixed_date_formats");
        if (c.format_violations, c.values_checked) != (10, 12_000)
            || !quality
                .exact_dimensions()
                .is_some_and(|dims| dims.iter().any(|d| d == "consistency"))
            || m.is_none_or(|e| {
                (e.checked, e.failing, e.coverage) != (12_000, 10, ContributionCoverage::Complete)
            })
        {
            wrong.push(format!(
                "[large_{engine:?}] violations={} of {}, exact={:?}, entry={m:?}",
                c.format_violations,
                c.values_checked,
                quality.exact_dimensions()
            ));
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn gate_names_majority_order_and_legacy_baseline_is_not_comparable() {
    let report = profile_csv(&example_values());

    // Gate rule names the failing values and the majority order.
    let gate = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Consistency, 95.0)
        .evaluate(&report)
        .unwrap();
    assert_eq!(gate.checks.len(), 1);
    assert_eq!(gate.checks[0].status, CheckStatus::Failed);
    let msg = &gate.checks[0].message;
    assert!(
        msg.contains("d, 1 of 10 dates in a minority format (majority day-first order)"),
        "unexpected gate message: {msg}"
    );

    // Month-first majority names month-first order in the gate message.
    let mut mf = vec!["02/13/2026".to_string(); 9];
    mf.push("13/02/2026".to_string());
    let mf_report = profile_csv(&mf);
    let mf_gate = QualityPolicy::new()
        .min_dimension_score(QualityDimension::Consistency, 95.0)
        .evaluate(&mf_report)
        .unwrap();
    assert!(
        mf_gate.checks[0]
            .message
            .contains("d, 1 of 10 dates in a minority format (majority month-first order)"),
        "unexpected month-first gate message: {}",
        mf_gate.checks[0].message
    );

    // Simulate a pre-#1451 baseline on the exact same data (consistency scored 100,
    // `metric_semantics.slash_date_consistency` absent).
    let mut legacy_doc = serde_json::to_value(&report).unwrap();
    let removed = legacy_doc["metric_semantics"]
        .as_object_mut()
        .unwrap()
        .remove("slash_date_consistency");
    assert_eq!(removed, Some(json!("majority_order")));
    legacy_doc["quality"]["scores"]["dimension_scores"]["consistency"] = json!(100.0);
    legacy_doc["quality"]["scores"]["overall_score"] = json!(100.0);
    legacy_doc["quality"]["metrics"]["consistency"]["format_violations"] = json!(0);
    let legacy: ProfileReport = serde_json::from_value(legacy_doc).unwrap();
    assert_eq!(
        legacy
            .metric_semantics
            .as_ref()
            .and_then(|s| s.slash_date_consistency),
        None
    );

    let delta = ReportDelta::between(&legacy, &report);
    assert_eq!(delta.metric_semantics.comparable, None);

    let comparison = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Consistency, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0)
        .evaluate_against(&report, &ReportSide::from_report(&legacy))
        .unwrap();

    let dimensions: Vec<_> = comparison.checks.iter().map(|c| c.dimension).collect();
    assert_eq!(dimensions.len(), 3, "{dimensions:?}");
    for expected in [
        None,
        Some(QualityDimension::Consistency),
        Some(QualityDimension::Completeness),
    ] {
        assert!(
            dimensions.contains(&expected),
            "{expected:?} in {dimensions:?}"
        );
    }
    for check in &comparison.checks {
        match check.dimension {
            None | Some(QualityDimension::Consistency) => {
                assert!(
                    matches!(
                        check.not_evaluated(),
                        Some(NotEvaluated::DefinitionNotComparable { definition, .. })
                            if definition == "slash_date_consistency"
                    ),
                    "expected definition_not_comparable(slash_date_consistency) for {:?}, got {:?}",
                    check.dimension,
                    check
                );
            }
            Some(QualityDimension::Completeness) => {
                assert_eq!(
                    check.status,
                    CheckStatus::Passed,
                    "unaffected completeness check should pass: {check:?}"
                );
            }
            other => panic!("unexpected dimension {other:?}"),
        }
    }
}
