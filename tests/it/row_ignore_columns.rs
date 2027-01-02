//! Exclude named columns from every whole-row measure: `duplicate_rows`
//! (with its finding, `max_duplicate_rows` and score) and the whole-row
//! fingerprint behind `max_unchanged_days` (#1661, #1710).

use std::io::{Cursor, Write};
use std::sync::Arc;

use dataprof::{
    CheckCode, CheckStatus, DataProfilerError, DataSource, ExecutionMetadata, FileFormat,
    FindingCode, FindingPolicy, MetricValue, NaiveDate, NotEvaluated, NullValues, ProfileReport,
    Profiler, QualityDimension, QualityPolicy, ReportDelta, ReportSide, StopCondition, Verdict,
};
use dataprof_core::ingested::IngestedCell;
use dataprof_csv::{CsvParserConfig, analyze_csv_file_with_options};
use dataprof_runtime::StreamingColumnCollection;
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::{Value, json};

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn evaluate_unchanged(
    current: &ProfileReport,
    baseline: &ProfileReport,
    days: u32,
) -> dataprof::GateResult {
    QualityPolicy::new()
        .max_unchanged_days(days)
        .evaluate_against(current, &ReportSide::from_report(baseline))
        .unwrap()
}

fn duplicate_rows_of(report: &ProfileReport) -> Option<usize> {
    report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.uniqueness.as_ref())
        .map(|u| u.duplicate_rows)
}

fn uniqueness_score_of(report: &ProfileReport) -> Option<f64> {
    report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.dimension_score(QualityDimension::Uniqueness))
}

fn overall_score_of(report: &ProfileReport) -> Option<f64> {
    report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.overall_score())
}

fn complete_records_ratio_of(report: &ProfileReport) -> Option<f64> {
    report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.completeness.as_ref())
        .map(|c| c.complete_records_ratio)
}

struct Row {
    id: i64,
    city: &'static str,
    amount: i64,
    load_id: String,
    row_id: String,
}

fn dlt_rows(count: usize, load_tag: &str) -> Vec<Row> {
    const CITIES: [&str; 5] = ["Rome", "Milan", "Turin", "Naples", "Bologna"];
    (0..count)
        .map(|i| Row {
            id: (i + 1) as i64,
            city: CITIES[i % CITIES.len()],
            amount: ((i * 7) % 100 + 10) as i64,
            load_id: format!("1735{load_tag}.001"),
            row_id: format!("dlt_{load_tag}_{i:04}"),
        })
        .collect()
}

struct IssueRow {
    id: i64,
    amount: i64,
    load_id: String,
    row_id: String,
}

fn issue_1710_rows(unique_count: usize, date_and_uuid: bool) -> Vec<IssueRow> {
    let mut out = Vec::with_capacity(unique_count * 2);
    let labels = if date_and_uuid {
        ["2026-12-30", "2026-12-31"]
    } else {
        ["load_a", "load_b"]
    };
    for (day_idx, day_label) in labels.iter().enumerate() {
        for i in 0..unique_count {
            let row_id = if date_and_uuid {
                format!("00000000-0000-4000-8000-{day_idx:04}{i:08}")
            } else {
                format!("row-{day_idx}-{i:04}")
            };
            out.push(IssueRow {
                id: i as i64,
                amount: (i % 7) as i64,
                load_id: (*day_label).to_string(),
                row_id,
            });
        }
    }
    out
}

fn rows_to_csv(rows: &[Row]) -> String {
    let mut out = String::from("id,city,amount,_dlt_load_id,_dlt_id\n");
    for row in rows {
        out.push_str(&format!(
            "{},{},{},{},{}\n",
            row.id, row.city, row.amount, row.load_id, row.row_id
        ));
    }
    out
}

fn issue_rows_to_csv(rows: &[IssueRow], with_loader: bool) -> String {
    let mut out = if with_loader {
        String::from("id,amount,_load_id,_row_id\n")
    } else {
        String::from("id,amount\n")
    };
    for row in rows {
        if with_loader {
            out.push_str(&format!(
                "{},{},{},{}\n",
                row.id, row.amount, row.load_id, row.row_id
            ));
        } else {
            out.push_str(&format!("{},{}\n", row.id, row.amount));
        }
    }
    out
}

fn issue_rows_to_json(rows: &[IssueRow], with_loader: bool) -> String {
    let items: Vec<Value> = rows
        .iter()
        .map(|row| {
            if with_loader {
                json!({
                    "id": row.id,
                    "amount": row.amount,
                    "_load_id": row.load_id,
                    "_row_id": row.row_id,
                })
            } else {
                json!({
                    "id": row.id,
                    "amount": row.amount,
                })
            }
        })
        .collect();
    serde_json::to_string(&items).unwrap()
}

fn issue_rows_to_jsonl(rows: &[IssueRow], with_loader: bool) -> String {
    let mut out = String::new();
    for row in rows {
        let obj = if with_loader {
            json!({
                "id": row.id,
                "amount": row.amount,
                "_load_id": row.load_id,
                "_row_id": row.row_id,
            })
        } else {
            json!({
                "id": row.id,
                "amount": row.amount,
            })
        };
        out.push_str(&serde_json::to_string(&obj).unwrap());
        out.push('\n');
    }
    out
}

#[cfg(feature = "arrow")]
fn issue_rows_to_batch(rows: &[IssueRow], with_loader: bool) -> arrow::record_batch::RecordBatch {
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ];
    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.amount))),
    ];
    if with_loader {
        fields.push(Field::new("_load_id", DataType::Utf8, false));
        fields.push(Field::new("_row_id", DataType::Utf8, false));
        cols.push(Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.load_id.as_str()),
        )));
        cols.push(Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.row_id.as_str()),
        )));
    }
    arrow::record_batch::RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap()
}

fn rows_to_json(rows: &[Row]) -> String {
    let items: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "id": row.id,
                "city": row.city,
                "amount": row.amount,
                "_dlt_load_id": row.load_id,
                "_dlt_id": row.row_id,
            })
        })
        .collect();
    serde_json::to_string(&items).unwrap()
}

fn rows_to_jsonl(rows: &[Row]) -> String {
    let mut out = String::new();
    for row in rows {
        out.push_str(
            &serde_json::to_string(&json!({
                "id": row.id,
                "city": row.city,
                "amount": row.amount,
                "_dlt_load_id": row.load_id,
                "_dlt_id": row.row_id,
            }))
            .unwrap(),
        );
        out.push('\n');
    }
    out
}

#[cfg(feature = "arrow")]
fn rows_to_batch(rows: &[Row]) -> arrow::record_batch::RecordBatch {
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("_dlt_load_id", DataType::Utf8, false),
        Field::new("_dlt_id", DataType::Utf8, false),
    ]));
    arrow::record_batch::RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.id))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.city))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.amount))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.load_id.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.row_id.as_str()),
            )),
        ],
    )
    .unwrap()
}

#[cfg(feature = "parquet")]
fn write_parquet(path: &std::path::Path, batch: &arrow::record_batch::RecordBatch) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn profile_issue_route(
    route: &str,
    rows: &[IssueRow],
    with_loader: bool,
    ignore: &[&str],
) -> Result<ProfileReport, DataProfilerError> {
    let mut profiler = Profiler::new();
    if !ignore.is_empty() {
        profiler = profiler.row_ignore_columns(ignore.iter().map(|s| s.to_string()).collect());
    }
    match route {
        "csv_file" => {
            let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
            file.write_all(issue_rows_to_csv(rows, with_loader).as_bytes())
                .unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        "csv_bytes" => profiler.content_digest(false).analyze_bytes(
            issue_rows_to_csv(rows, with_loader).into_bytes(),
            FileFormat::Csv,
            "twice.csv",
        ),
        "csv_reader" => profiler.analyze_reader(
            Cursor::new(issue_rows_to_csv(rows, with_loader).into_bytes()),
            FileFormat::Csv,
            "twice_stream.csv",
        ),
        "json_file" => {
            let mut file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
            file.write_all(issue_rows_to_json(rows, with_loader).as_bytes())
                .unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        "jsonl_file" => {
            let mut file = tempfile::Builder::new()
                .suffix(".jsonl")
                .tempfile()
                .unwrap();
            file.write_all(issue_rows_to_jsonl(rows, with_loader).as_bytes())
                .unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        #[cfg(feature = "parquet")]
        "parquet_file" => {
            let file = tempfile::Builder::new()
                .suffix(".parquet")
                .tempfile()
                .unwrap();
            write_parquet(file.path(), &issue_rows_to_batch(rows, with_loader));
            profiler.analyze_file(file.path())
        }
        #[cfg(feature = "arrow")]
        "arrow_batches" => {
            let batch = issue_rows_to_batch(rows, with_loader);
            let schema = batch.schema();
            let mid = batch.num_rows() / 2;
            let batches = if batch.num_rows() > 1 {
                vec![
                    batch.slice(0, mid),
                    batch.slice(mid, batch.num_rows() - mid),
                ]
            } else {
                vec![batch]
            };
            profiler.analyze_batches(
                schema,
                batches.into_iter().map(Ok::<_, DataProfilerError>),
                "twice_arrow",
            )
        }
        "analyze_rows" => {
            let mut names = vec!["id".to_string(), "amount".to_string()];
            let mut cols: Vec<Vec<String>> = vec![
                rows.iter().map(|r| r.id.to_string()).collect(),
                rows.iter().map(|r| r.amount.to_string()).collect(),
            ];
            if with_loader {
                names.push("_load_id".to_string());
                names.push("_row_id".to_string());
                cols.push(rows.iter().map(|r| r.load_id.clone()).collect());
                cols.push(rows.iter().map(|r| r.row_id.clone()).collect());
            }
            profiler.analyze_rows(
                names,
                cols,
                rows.len(),
                |col, idx| IngestedCell::present_text(&col[idx]),
                |row_count, column_count| DataSource::DataFrame {
                    name: "twice_rows".to_string(),
                    source_library: dataprof::DataFrameLibrary::Custom("rows".to_string()),
                    row_count,
                    column_count,
                    memory_bytes: None,
                    columns_declared: Some(true),
                },
            )
        }
        other => panic!("unknown route {other}"),
    }
}

fn profile_route(
    route: &str,
    rows: &[Row],
    on: &str,
    ignore: &[&str],
    columns: Option<Vec<String>>,
) -> Result<ProfileReport, dataprof::DataProfilerError> {
    let mut profiler = Profiler::new().reference_date(day(on));
    if !ignore.is_empty() {
        profiler = profiler.row_ignore_columns(ignore.iter().map(|s| s.to_string()).collect());
    }
    if let Some(cols) = columns {
        profiler = profiler.columns(cols);
    }
    match route {
        "csv_file" => {
            let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
            file.write_all(rows_to_csv(rows).as_bytes()).unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        "csv_bytes" => profiler.content_digest(false).analyze_bytes(
            rows_to_csv(rows).into_bytes(),
            FileFormat::Csv,
            "dlt.csv",
        ),
        "csv_reader" => profiler.analyze_reader(
            Cursor::new(rows_to_csv(rows).into_bytes()),
            FileFormat::Csv,
            "dlt_stream.csv",
        ),
        "json_file" => {
            let mut file = tempfile::Builder::new().suffix(".json").tempfile().unwrap();
            file.write_all(rows_to_json(rows).as_bytes()).unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        "jsonl_file" => {
            let mut file = tempfile::Builder::new()
                .suffix(".jsonl")
                .tempfile()
                .unwrap();
            file.write_all(rows_to_jsonl(rows).as_bytes()).unwrap();
            file.flush().unwrap();
            profiler.content_digest(false).analyze_file(file.path())
        }
        #[cfg(feature = "parquet")]
        "parquet_file" => {
            let file = tempfile::Builder::new()
                .suffix(".parquet")
                .tempfile()
                .unwrap();
            write_parquet(file.path(), &rows_to_batch(rows));
            profiler.analyze_file(file.path())
        }
        #[cfg(feature = "arrow")]
        "arrow_batches" => {
            let batch = rows_to_batch(rows);
            let schema = batch.schema();
            let mid = batch.num_rows() / 2;
            let batches = if batch.num_rows() > 1 {
                vec![
                    batch.slice(0, mid),
                    batch.slice(mid, batch.num_rows() - mid),
                ]
            } else {
                vec![batch]
            };
            profiler.analyze_batches(
                schema,
                batches.into_iter().map(Ok::<_, DataProfilerError>),
                "dlt_arrow",
            )
        }
        "analyze_rows" => {
            let names = vec![
                "id".to_string(),
                "city".to_string(),
                "amount".to_string(),
                "_dlt_load_id".to_string(),
                "_dlt_id".to_string(),
            ];
            let cols: Vec<Vec<String>> = vec![
                rows.iter().map(|r| r.id.to_string()).collect(),
                rows.iter().map(|r| r.city.to_string()).collect(),
                rows.iter().map(|r| r.amount.to_string()).collect(),
                rows.iter().map(|r| r.load_id.clone()).collect(),
                rows.iter().map(|r| r.row_id.clone()).collect(),
            ];
            profiler.analyze_rows(
                names,
                cols,
                rows.len(),
                |col, idx| IngestedCell::present_text(&col[idx]),
                |row_count, column_count| DataSource::DataFrame {
                    name: "dlt_rows".to_string(),
                    source_library: dataprof::DataFrameLibrary::Custom("rows".to_string()),
                    row_count,
                    column_count,
                    memory_bytes: None,
                    columns_declared: Some(true),
                },
            )
        }
        other => panic!("unknown route {other}"),
    }
}

fn all_routes() -> Vec<&'static str> {
    let mut routes = vec![
        "csv_file",
        "csv_bytes",
        "csv_reader",
        "json_file",
        "jsonl_file",
        "analyze_rows",
    ];
    #[cfg(feature = "parquet")]
    routes.push("parquet_file");
    #[cfg(feature = "arrow")]
    routes.push("arrow_batches");
    routes
}

#[test]
fn twice_loaded_table_duplicate_rows_across_routes() {
    let plain_loader_rows = issue_1710_rows(200, false);
    let date_uuid_rows = issue_1710_rows(200, true);
    let mut wrong = Vec::new();

    for route in all_routes() {
        // Case A: non-date/non-pattern loader strings (same assessed dimensions as without loader columns).
        let without_loader = profile_issue_route(route, &plain_loader_rows, false, &[]).unwrap();
        let with_loader_plain = profile_issue_route(route, &plain_loader_rows, true, &[]).unwrap();
        let with_loader_ignored = profile_issue_route(
            route,
            &plain_loader_rows,
            true,
            &["_row_id", "_load_id", "_row_id"],
        )
        .unwrap();

        // Without the option, loader columns hide the repeated rows.
        if duplicate_rows_of(&with_loader_plain) != Some(0) {
            wrong.push(format!(
                "{route}/plain_dupes: got {:?}",
                duplicate_rows_of(&with_loader_plain)
            ));
        }
        let plain_gate = QualityPolicy::new()
            .max_duplicate_rows(0)
            .evaluate(&with_loader_plain)
            .unwrap();
        if plain_gate.verdict != Verdict::Pass {
            wrong.push(format!("{route}/plain_gate: {:?}", plain_gate.verdict));
        }

        // With row_ignore_columns, duplicate_rows, scores, finding and gate match the rows without loader columns.
        if duplicate_rows_of(&with_loader_ignored) != Some(200)
            || duplicate_rows_of(&without_loader) != Some(200)
        {
            wrong.push(format!(
                "{route}/ignored_dupes: ignored={:?} without={:?}",
                duplicate_rows_of(&with_loader_ignored),
                duplicate_rows_of(&without_loader)
            ));
        }
        let u_ignored = with_loader_ignored
            .quality
            .as_ref()
            .and_then(|q| q.metrics.uniqueness.as_ref())
            .unwrap();
        let u_without = without_loader
            .quality
            .as_ref()
            .and_then(|q| q.metrics.uniqueness.as_ref())
            .unwrap();
        if u_ignored.rows_checked != 400
            || u_ignored.duplicate_rows_approximate != u_without.duplicate_rows_approximate
            || u_ignored.duplicate_rows_exact_limit != u_without.duplicate_rows_exact_limit
        {
            wrong.push(format!(
                "{route}/uniqueness_fields: ignored={u_ignored:?} without={u_without:?}"
            ));
        }
        if overall_score_of(&with_loader_ignored) != overall_score_of(&without_loader)
            || overall_score_of(&with_loader_ignored) != Some(87.5)
            || uniqueness_score_of(&with_loader_ignored) != uniqueness_score_of(&without_loader)
            || uniqueness_score_of(&with_loader_ignored) != Some(50.0)
        {
            wrong.push(format!(
                "{route}/score: ignored=({:?}, {:?}) without=({:?}, {:?})",
                overall_score_of(&with_loader_ignored),
                uniqueness_score_of(&with_loader_ignored),
                overall_score_of(&without_loader),
                uniqueness_score_of(&without_loader),
            ));
        }
        let findings = FindingPolicy::default()
            .evaluate(&with_loader_ignored)
            .unwrap();
        let has_dup_finding = findings
            .findings
            .iter()
            .any(|f| f.code == FindingCode::DuplicateRows);
        if !has_dup_finding {
            wrong.push(format!("{route}/finding: missing duplicate_rows finding"));
        }
        let gate = QualityPolicy::new()
            .max_duplicate_rows(0)
            .evaluate(&with_loader_ignored)
            .unwrap();
        if gate.verdict != Verdict::Fail
            || gate.checks[0].code != CheckCode::MaxDuplicateRows
            || gate.checks[0].observed != Some(MetricValue::Count(200))
        {
            wrong.push(format!("{route}/gate: {gate:?}"));
        }
        let recorded = with_loader_ignored
            .analysis_settings
            .as_ref()
            .map(|s| s.row_ignore_columns.clone());
        if recorded != Some(vec!["_load_id".to_string(), "_row_id".to_string()]) {
            wrong.push(format!("{route}/settings: {recorded:?}"));
        }

        // Case B: exact #1710 date + UUID loader columns. Ignored columns stay
        // in the report (so Timeliness/Validity are assessed on them), while
        // duplicate_rows is 200, uniqueness score is 50.0, finding fires, and
        // max_duplicate_rows=0 fails.
        let issue_ignored =
            profile_issue_route(route, &date_uuid_rows, true, &["_load_id", "_row_id"]).unwrap();
        let issue_gate = QualityPolicy::new()
            .max_duplicate_rows(0)
            .evaluate(&issue_ignored)
            .unwrap();
        let issue_finding = FindingPolicy::default()
            .evaluate(&issue_ignored)
            .unwrap()
            .findings
            .iter()
            .any(|f| f.code == FindingCode::DuplicateRows);
        if duplicate_rows_of(&issue_ignored) != Some(200)
            || uniqueness_score_of(&issue_ignored) != Some(50.0)
            || !issue_finding
            || issue_gate.verdict != Verdict::Fail
        {
            wrong.push(format!(
                "{route}/date_uuid: dupes={:?} uniq={:?} finding={issue_finding} verdict={:?}",
                duplicate_rows_of(&issue_ignored),
                uniqueness_score_of(&issue_ignored),
                issue_gate.verdict,
            ));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn ignored_columns_keep_single_column_key_and_completeness_metrics() {
    let csv = "\
id,val,_load_id,_row_id
1,a,run1,r1
1,a,,r2
2,b,run1,r3
";
    let jsonl = "\
{\"id\":1,\"val\":\"a\",\"_load_id\":\"run1\",\"_row_id\":\"r1\"}
{\"id\":1,\"val\":\"a\",\"_load_id\":null,\"_row_id\":\"r2\"}
{\"id\":2,\"val\":\"b\",\"_load_id\":\"run1\",\"_row_id\":\"r3\"}
";
    let mut wrong = Vec::new();
    for (route, format, data) in [
        ("csv_arrow", FileFormat::Csv, csv),
        ("jsonl_streaming", FileFormat::Jsonl, jsonl),
    ] {
        let plain = Profiler::new()
            .identifier_columns(vec!["_row_id".into()])
            .unique_keys(vec![vec!["_load_id".into(), "_row_id".into()]])
            .analyze_bytes(data.as_bytes().to_vec(), format.clone(), route)
            .unwrap();
        let ignored = Profiler::new()
            .identifier_columns(vec!["_row_id".into()])
            .unique_keys(vec![vec!["_load_id".into(), "_row_id".into()]])
            .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
            .analyze_bytes(data.as_bytes().to_vec(), format, route)
            .unwrap();

        if duplicate_rows_of(&plain) != Some(0) || duplicate_rows_of(&ignored) != Some(1) {
            wrong.push(format!(
                "{route}/dupes: plain={:?} ignored={:?}",
                duplicate_rows_of(&plain),
                duplicate_rows_of(&ignored)
            ));
        }
        // Record completeness still sees the null in `_load_id` (2 of 3 complete).
        if complete_records_ratio_of(&ignored) != complete_records_ratio_of(&plain)
            || complete_records_ratio_of(&ignored).is_none_or(|r| (r - (200.0 / 3.0)).abs() > 0.01)
        {
            wrong.push(format!(
                "{route}/completeness: plain={:?} ignored={:?}",
                complete_records_ratio_of(&plain),
                complete_records_ratio_of(&ignored)
            ));
        }
        // Ignored column's null count stays 1.
        let load_col = ignored
            .column_profiles
            .iter()
            .find(|c| c.name == "_load_id")
            .unwrap();
        if load_col.null_count != 1 {
            wrong.push(format!("{route}/null_count: {}", load_col.null_count));
        }
        // key_uniqueness on `_row_id` stays 100.0.
        let key_u_plain = plain
            .quality
            .as_ref()
            .and_then(|q| q.metrics.uniqueness.as_ref())
            .and_then(|u| u.key_uniqueness);
        let key_u_ignored = ignored
            .quality
            .as_ref()
            .and_then(|q| q.metrics.uniqueness.as_ref())
            .and_then(|u| u.key_uniqueness);
        if key_u_ignored != key_u_plain || key_u_ignored != Some(100.0) {
            wrong.push(format!(
                "{route}/key_uniqueness: plain={key_u_plain:?} ignored={key_u_ignored:?}"
            ));
        }
        // composite_keys / unique_keys and unique_columns on ignored columns stay unchanged.
        if ignored.composite_keys != plain.composite_keys {
            wrong.push(format!(
                "{route}/composite_keys: plain={:?} ignored={:?}",
                plain.composite_keys, ignored.composite_keys
            ));
        }
        let gate = QualityPolicy::new()
            .unique_columns(["_row_id"])
            .unique_keys([["_load_id", "_row_id"]])
            .max_duplicate_rows(0)
            .evaluate(&ignored)
            .unwrap();
        let by_code = |code: CheckCode| {
            gate.checks
                .iter()
                .find(|c| c.code == code)
                .map(|c| c.status.clone())
        };
        if by_code(CheckCode::UniqueColumn) != Some(CheckStatus::Passed)
            || by_code(CheckCode::UniqueKey) != Some(CheckStatus::Passed)
            || by_code(CheckCode::MaxDuplicateRows) != Some(CheckStatus::Failed)
        {
            wrong.push(format!("{route}/gate: {:?}", gate.checks));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn duplicate_row_shapes_positions_nulls_late_ragged_nested_and_edge_counts() {
    let mut wrong = Vec::new();

    // 1. Position of ignored columns: first, middle, last, two adjacent.
    let position_cases: &[(&str, &str, &[&str], usize)] = &[
        ("first", "meta,a,b\nx1,1,p\nx2,1,p\nx3,2,q\n", &["meta"], 1),
        ("middle", "a,meta,b\n1,x1,p\n1,x2,p\n2,x3,q\n", &["meta"], 1),
        ("last", "a,b,meta\n1,p,x1\n1,p,x2\n2,q,x3\n", &["meta"], 1),
        (
            "two_adjacent",
            "a,m1,m2,b\n1,x1,y1,p\n1,x2,y2,p\n2,x3,y3,q\n",
            &["m1", "m2"],
            1,
        ),
        // Values that could run together across a skipped column.
        (
            "boundary_collision",
            "a,meta,b\na,x1,b|c\na|b,x2,c\n",
            &["meta"],
            0,
        ),
        // All kept cells null with different ignored values -> duplicate!
        ("all_kept_null", "a,b,meta\n,,x1\n,,x2\n", &["meta"], 1),
        // Null in kept column vs non-null in another position -> distinct.
        (
            "null_position_kept",
            "a,meta,b\n,x1,y\ny,x2,\n",
            &["meta"],
            0,
        ),
        // One row -> 0 duplicates.
        ("one_row", "a,meta\n1,x1\n", &["meta"], 0),
    ];

    for &(label, csv, ignore, expected_dupes) in position_cases {
        let ignore_vec: Vec<String> = ignore.iter().map(|s| s.to_string()).collect();
        let arrow_report = Profiler::new()
            .row_ignore_columns(ignore_vec.clone())
            .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, label)
            .unwrap();
        let stream_report = Profiler::new()
            .row_ignore_columns(ignore_vec)
            .analyze_reader(Cursor::new(csv.as_bytes()), FileFormat::Csv, label)
            .unwrap();
        if duplicate_rows_of(&arrow_report) != Some(expected_dupes)
            || duplicate_rows_of(&stream_report) != Some(expected_dupes)
        {
            wrong.push(format!(
                "shape/{label}: expected={expected_dupes} arrow={:?} stream={:?}",
                duplicate_rows_of(&arrow_report),
                duplicate_rows_of(&stream_report),
            ));
        }
    }

    // 2. Zero rows (header-only CSV): no duplicates and no error.
    let zero_csv = "id,meta\n";
    let zero_arrow = Profiler::new()
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(zero_csv.as_bytes().to_vec(), FileFormat::Csv, "zero.csv")
        .unwrap();
    let zero_stream = Profiler::new()
        .row_ignore_columns(vec!["meta".into()])
        .analyze_reader(
            Cursor::new(zero_csv.as_bytes()),
            FileFormat::Csv,
            "zero.csv",
        )
        .unwrap();
    if zero_arrow.execution.rows_processed != 0 || zero_stream.execution.rows_processed != 0 {
        wrong.push(format!(
            "zero_rows: arrow={} stream={}",
            zero_arrow.execution.rows_processed, zero_stream.execution.rows_processed
        ));
    }

    // 3. Empty text vs null with NullValues::typed_only().
    let typed_null_jsonl = "\
{\"a\":\"\",\"meta\":\"x1\"}
{\"a\":null,\"meta\":\"x2\"}
{\"a\":\"\",\"meta\":\"x3\"}
";
    let typed_null = Profiler::new()
        .null_values(NullValues::typed_only())
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            typed_null_jsonl.as_bytes().to_vec(),
            FileFormat::Jsonl,
            "typed_null.jsonl",
        )
        .unwrap();
    if duplicate_rows_of(&typed_null) != Some(1) {
        wrong.push(format!(
            "typed_only_empty_vs_null: got {:?}",
            duplicate_rows_of(&typed_null)
        ));
    }

    // 4. Ignored column appearing only in later JSONL records.
    let late_jsonl = "\
{\"id\":1,\"val\":\"a\"}
{\"id\":1,\"val\":\"a\",\"meta\":\"run2\"}
{\"id\":2,\"val\":\"b\",\"meta\":{\"nested\":[1,2]}}
{\"id\":2,\"val\":\"b\",\"meta\":{\"nested\":[9,9]}}
";
    let late = Profiler::new()
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            late_jsonl.as_bytes().to_vec(),
            FileFormat::Jsonl,
            "late.jsonl",
        )
        .unwrap();
    if duplicate_rows_of(&late) != Some(2) {
        wrong.push(format!("late_jsonl: got {:?}", duplicate_rows_of(&late)));
    }

    // 5. Ragged CSV rows (short row missing trailing ignored column vs full row).
    let ragged_csv = "id,val,meta\n1,a\n1,a,run2\n2\n2,,run3\n";
    let ragged_arrow = Profiler::new()
        .csv_flexible(true)
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            ragged_csv.as_bytes().to_vec(),
            FileFormat::Csv,
            "ragged.csv",
        )
        .unwrap();
    let ragged_stream = Profiler::new()
        .csv_flexible(true)
        .row_ignore_columns(vec!["meta".into()])
        .analyze_reader(
            Cursor::new(ragged_csv.as_bytes()),
            FileFormat::Csv,
            "ragged.csv",
        )
        .unwrap();
    if duplicate_rows_of(&ragged_arrow) != Some(2) || duplicate_rows_of(&ragged_stream) != Some(2) {
        wrong.push(format!(
            "ragged_csv: arrow={:?} stream={:?}",
            duplicate_rows_of(&ragged_arrow),
            duplicate_rows_of(&ragged_stream)
        ));
    }

    // 6. Nested Arrow Struct column ignored -> duplicates still counted and null struct affects completeness.
    #[cfg(feature = "arrow")]
    {
        use arrow::array::{Int64Array, StringArray, StructArray};
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::{DataType, Field, Fields, Schema};
        let nested_fields = Fields::from(vec![Field::new("run", DataType::Int64, false)]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Utf8, false),
            Field::new("meta", DataType::Struct(nested_fields.clone()), true),
        ]));
        let struct_arr = StructArray::new(
            nested_fields,
            vec![Arc::new(Int64Array::from_iter_values([1, 2, 3]))],
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let batch = arrow::record_batch::RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values([1, 1, 2])),
                Arc::new(StringArray::from_iter_values(["a", "a", "b"])),
                Arc::new(struct_arr),
            ],
        )
        .unwrap();
        let rep = Profiler::new()
            .row_ignore_columns(vec!["meta".into()])
            .analyze_batches(schema, [Ok::<_, DataProfilerError>(batch)], "nested_dup")
            .unwrap();
        if duplicate_rows_of(&rep) != Some(1) {
            wrong.push(format!(
                "arrow_nested_dup: got {:?}",
                duplicate_rows_of(&rep)
            ));
        }
        if complete_records_ratio_of(&rep).is_none_or(|r| (r - (200.0 / 3.0)).abs() > 0.01) {
            wrong.push(format!(
                "arrow_nested_completeness: got {:?}",
                complete_records_ratio_of(&rep)
            ));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn names_trimming_duplicates_and_group_by() {
    let mut wrong = Vec::new();

    // Duplicate header names are still rejected.
    let dup_hdr = Profiler::new()
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            b"id,id,meta\n1,1,x\n".to_vec(),
            FileFormat::Csv,
            "dup_hdr.csv",
        );
    if dup_hdr.is_ok() {
        wrong.push("dup_hdr: accepted duplicate header names".into());
    }

    // Header paired after trimming with CsvParserConfig::trim_whitespace.
    let mut trimmed_file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    trimmed_file
        .write_all(b" id , meta \n1,x1\n1,x2\n2,x3\n")
        .unwrap();
    trimmed_file.flush().unwrap();
    let options = dataprof::AnalysisOptions::default().with_row_ignore_columns(vec!["meta".into()]);
    let trimmed = analyze_csv_file_with_options(
        trimmed_file.path(),
        &CsvParserConfig {
            trim_whitespace: true,
            ..CsvParserConfig::default()
        },
        &options,
    );
    match trimmed {
        Ok(report) => {
            if duplicate_rows_of(&report) != Some(1) {
                wrong.push(format!(
                    "trimmed_header: expected 1 dup, got {:?}",
                    duplicate_rows_of(&report)
                ));
            }
        }
        Err(err) => wrong.push(format!("trimmed_header: unexpected error {err}")),
    }
    let untrimmed =
        analyze_csv_file_with_options(trimmed_file.path(), &CsvParserConfig::default(), &options);
    if untrimmed.is_ok() {
        wrong.push("untrimmed_header: accepted untrimmed name".into());
    }

    // group_by together with row_ignore_columns: table-level duplicate_rows follows
    // row_ignore_columns, and groups remain valid (groups carry no duplicate count).
    let grouped_csv = "region,id,meta\nEU,1,r1\nEU,1,r2\nUS,2,r3\nUS,2,r4\n";
    let grouped_jsonl = "\
{\"region\":\"EU\",\"id\":1,\"meta\":\"r1\"}
{\"region\":\"EU\",\"id\":1,\"meta\":\"r2\"}
{\"region\":\"US\",\"id\":2,\"meta\":\"r3\"}
{\"region\":\"US\",\"id\":2,\"meta\":\"r4\"}
";
    for (label, format, data) in [
        ("csv_group_by", FileFormat::Csv, grouped_csv),
        ("jsonl_group_by", FileFormat::Jsonl, grouped_jsonl),
    ] {
        let rep = Profiler::new()
            .group_by("region")
            .row_ignore_columns(vec!["meta".into()])
            .analyze_bytes(data.as_bytes().to_vec(), format, label)
            .unwrap();
        if duplicate_rows_of(&rep) != Some(2) || rep.groups.is_none() {
            wrong.push(format!(
                "{label}: dupes={:?} has_groups={}",
                duplicate_rows_of(&rep),
                rep.groups.is_some()
            ));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn exact_limit_approximate_and_memory_behaviour() {
    // 1. Exact limit boundary: 50 distinct kept rows loaded twice (100 rows), limit = 60.
    //    Without row_ignore_columns: 100 distinct rows > 60 -> spills to approximate.
    //    With row_ignore_columns: 50 distinct kept rows <= 60 -> stays exact with 50 duplicates!
    let rows_50 = issue_1710_rows(50, false);
    let csv_50 = issue_rows_to_csv(&rows_50, true);
    let jsonl_50 = issue_rows_to_jsonl(&rows_50, true);

    for (label, format, data) in [
        ("csv_boundary", FileFormat::Csv, csv_50),
        ("jsonl_boundary", FileFormat::Jsonl, jsonl_50),
    ] {
        let plain = Profiler::new()
            .duplicate_rows_exact_limit(60)
            .analyze_bytes(data.as_bytes().to_vec(), format.clone(), label)
            .unwrap();
        let ignored = Profiler::new()
            .duplicate_rows_exact_limit(60)
            .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
            .analyze_bytes(data.into_bytes(), format, label)
            .unwrap();
        let u_plain = plain
            .quality
            .as_ref()
            .unwrap()
            .metrics
            .uniqueness
            .as_ref()
            .unwrap();
        let u_ignored = ignored
            .quality
            .as_ref()
            .unwrap()
            .metrics
            .uniqueness
            .as_ref()
            .unwrap();
        assert!(
            u_plain.duplicate_rows_approximate,
            "{label}: plain should spill above 60 distinct rows"
        );
        assert!(
            !u_ignored.duplicate_rows_approximate,
            "{label}: ignored has only 50 distinct kept rows so must stay exact"
        );
        assert_eq!(u_ignored.duplicate_rows, 50, "{label}");
        assert_eq!(u_ignored.duplicate_rows_exact_limit, Some(60), "{label}");
    }

    // 2. Above duplicate_rows_exact_limit: 150 distinct kept rows loaded twice (300 rows), limit = 50.
    //    Approximate count with row_ignore_columns matches the rows without loader columns.
    let rows_150 = issue_1710_rows(150, false);
    for (label, format, with_data, without_data) in [
        (
            "csv_approx",
            FileFormat::Csv,
            issue_rows_to_csv(&rows_150, true),
            issue_rows_to_csv(&rows_150, false),
        ),
        (
            "jsonl_approx",
            FileFormat::Jsonl,
            issue_rows_to_jsonl(&rows_150, true),
            issue_rows_to_jsonl(&rows_150, false),
        ),
    ] {
        let ignored = Profiler::new()
            .duplicate_rows_exact_limit(50)
            .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
            .analyze_bytes(with_data.into_bytes(), format.clone(), label)
            .unwrap();
        let without = Profiler::new()
            .duplicate_rows_exact_limit(50)
            .analyze_bytes(without_data.into_bytes(), format, label)
            .unwrap();
        let u_ignored = ignored
            .quality
            .as_ref()
            .unwrap()
            .metrics
            .uniqueness
            .as_ref()
            .unwrap();
        let u_without = without
            .quality
            .as_ref()
            .unwrap()
            .metrics
            .uniqueness
            .as_ref()
            .unwrap();
        assert!(u_ignored.duplicate_rows_approximate, "{label}");
        assert_eq!(
            u_ignored.duplicate_rows, u_without.duplicate_rows,
            "{label}"
        );
        assert_eq!(u_ignored.rows_checked, 300, "{label}");
        assert_eq!(u_ignored.duplicate_rows_exact_limit, Some(50), "{label}");
        let gate = QualityPolicy::new()
            .max_duplicate_rows(0)
            .evaluate(&ignored)
            .unwrap();
        assert_eq!(
            gate.checks[0].not_evaluated(),
            Some(&NotEvaluated::ApproximateCount),
            "{label}"
        );
    }
}

#[test]
fn parallel_threads_and_streaming_merge() {
    // 1. Large CSV (12,000 rows = 6,000 rows twice, spanning multiple Arrow batches)
    //    with threads(1) vs threads(3).
    let rows = issue_1710_rows(6_000, false);
    let csv = issue_rows_to_csv(&rows, true);
    let t1 = Profiler::new()
        .threads(1)
        .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
        .analyze_bytes(csv.as_bytes().to_vec(), FileFormat::Csv, "large.csv")
        .unwrap();
    let t3 = Profiler::new()
        .threads(3)
        .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
        .analyze_bytes(csv.into_bytes(), FileFormat::Csv, "large.csv")
        .unwrap();
    assert_eq!(duplicate_rows_of(&t1), Some(6_000));
    assert_eq!(duplicate_rows_of(&t3), Some(6_000));
    assert_eq!(overall_score_of(&t1), overall_score_of(&t3));
    assert_eq!(t1.row_fingerprint, t3.row_fingerprint);

    #[cfg(feature = "arrow")]
    {
        let batch = issue_rows_to_batch(&rows, true);
        let a1 = Profiler::new()
            .threads(1)
            .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
            .analyze_batches(
                batch.schema(),
                [Ok::<_, DataProfilerError>(batch.clone())],
                "large_arrow",
            )
            .unwrap();
        let a3 = Profiler::new()
            .threads(3)
            .row_ignore_columns(vec!["_load_id".into(), "_row_id".into()])
            .analyze_batches(
                batch.schema(),
                [Ok::<_, DataProfilerError>(batch)],
                "large_arrow",
            )
            .unwrap();
        assert_eq!(duplicate_rows_of(&a1), Some(6_000));
        assert_eq!(duplicate_rows_of(&a3), Some(6_000));
        assert_eq!(a1.row_fingerprint, t1.row_fingerprint);
        assert_eq!(a3.row_fingerprint, t1.row_fingerprint);
    }

    // 2. StreamingColumnCollection::merge:
    //    Partitions whose kept columns match in order stay comparable even when
    //    only one side saw a late ignored column or the ignored column sits at a
    //    different index.
    let ignored = vec!["meta".to_string()];
    let mut left = StreamingColumnCollection::new().with_row_ignore_columns(&ignored);
    left.process_record(
        &["id".into(), "val".into()],
        ["1".to_string(), "a".to_string()],
    );
    left.process_record(
        &["id".into(), "val".into()],
        ["2".to_string(), "b".to_string()],
    );

    let mut right = StreamingColumnCollection::new().with_row_ignore_columns(&ignored);
    right.process_record(
        &["meta".into(), "id".into(), "val".into()],
        ["run2".to_string(), "1".to_string(), "a".to_string()],
    );
    right.process_record(
        &["meta".into(), "id".into(), "val".into()],
        ["run3".to_string(), "3".to_string(), "c".to_string()],
    );

    left.merge(right);
    let summary = left
        .row_duplicate_summary()
        .expect("kept column order matches, so merged duplicates must remain comparable");
    assert_eq!(summary.rows_checked, 4);
    assert_eq!(summary.duplicate_rows, 1);

    // Partitions whose KEPT columns differ in order must still withhold duplicates.
    let mut reordered_left = StreamingColumnCollection::new().with_row_ignore_columns(&ignored);
    reordered_left.process_record(
        &["id".into(), "val".into(), "meta".into()],
        ["1".to_string(), "a".to_string(), "r1".to_string()],
    );
    let mut reordered_right = StreamingColumnCollection::new().with_row_ignore_columns(&ignored);
    reordered_right.process_record(
        &["val".into(), "id".into(), "meta".into()],
        ["a".to_string(), "1".to_string(), "r2".to_string()],
    );
    reordered_left.merge(reordered_right);
    assert!(
        reordered_left.row_duplicate_summary().is_none(),
        "reordered kept columns must remain incomparable"
    );
}

#[test]
fn score_drop_and_compare_with_row_ignore_columns() {
    let base_rows = dlt_rows(10, "0001");
    let mut dup_rows = dlt_rows(10, "0001");
    dup_rows.extend(dlt_rows(10, "0002"));

    let base_plain = profile_route("csv_bytes", &base_rows, "2026-01-01", &[], None).unwrap();
    let base_ignored = profile_route(
        "csv_bytes",
        &base_rows,
        "2026-01-01",
        &["_dlt_load_id", "_dlt_id"],
        None,
    )
    .unwrap();
    let curr_ignored = profile_route(
        "csv_bytes",
        &dup_rows,
        "2026-01-02",
        &["_dlt_id", "_dlt_load_id"],
        None,
    )
    .unwrap();
    let curr_one = profile_route("csv_bytes", &dup_rows, "2026-01-02", &["_dlt_id"], None).unwrap();

    // compare() reports differing row_ignore_columns under configuration.
    let diff_delta = ReportDelta::between(&base_plain, &curr_ignored);
    let diff_cfg = diff_delta
        .configuration
        .row_ignore_columns
        .as_ref()
        .expect("present when either side ignores columns");
    assert_eq!(diff_cfg.a, Some(Vec::new()));
    assert_eq!(
        diff_cfg.b,
        Some(vec!["_dlt_id".to_string(), "_dlt_load_id".to_string()])
    );
    assert_eq!(diff_cfg.same, Some(false));

    let same_delta = ReportDelta::between(&base_ignored, &curr_ignored);
    assert_eq!(
        same_delta
            .configuration
            .row_ignore_columns
            .as_ref()
            .and_then(|c| c.same),
        Some(true)
    );

    // Different row_ignore_columns leave max_quality_score_drop and
    // max_dimension_score_drop(Uniqueness) unevaluated with SettingChanged,
    // while non-uniqueness dimensions still evaluate.
    let score_policy = QualityPolicy::new()
        .max_quality_score_drop(0.0)
        .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0)
        .max_dimension_score_drop(QualityDimension::Completeness, 0.0);

    for (label, base, curr) in [
        ("none_vs_two", &base_plain, &curr_ignored),
        ("two_vs_one", &base_ignored, &curr_one),
    ] {
        let result = score_policy
            .evaluate_against(curr, &ReportSide::from_report(base))
            .unwrap();
        let overall = result
            .checks
            .iter()
            .find(|c| c.code == CheckCode::MaxQualityScoreDrop)
            .unwrap();
        let uniqueness = result
            .checks
            .iter()
            .find(|c| {
                c.code == CheckCode::MaxDimensionScoreDrop
                    && c.dimension == Some(QualityDimension::Uniqueness)
            })
            .unwrap();
        let completeness = result
            .checks
            .iter()
            .find(|c| {
                c.code == CheckCode::MaxDimensionScoreDrop
                    && c.dimension == Some(QualityDimension::Completeness)
            })
            .unwrap();
        assert!(
            matches!(
                overall.not_evaluated(),
                Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
            ),
            "{label}/overall: {overall:?}"
        );
        assert!(
            matches!(
                uniqueness.not_evaluated(),
                Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
            ),
            "{label}/uniqueness: {uniqueness:?}"
        );
        assert_eq!(
            completeness.status,
            CheckStatus::Passed,
            "{label}/completeness: {completeness:?}"
        );
    }

    // With no weight on uniqueness the lists do not move the overall score,
    // so it is compared; the uniqueness score still is not.
    let unweighted = |report: &ProfileReport| {
        let mut report = report.clone();
        let quality = report.quality.as_mut().unwrap();
        quality.metrics.score_weights.uniqueness = 0.0;
        report
    };
    let result = score_policy
        .evaluate_against(
            &unweighted(&curr_ignored),
            &ReportSide::from_report(&unweighted(&base_plain)),
        )
        .unwrap();
    for check in &result.checks {
        let ignored_differs = matches!(
            check.not_evaluated(),
            Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
        );
        assert_eq!(
            ignored_differs,
            check.dimension == Some(QualityDimension::Uniqueness),
            "unweighted: {check:?}"
        );
    }
    assert!(
        result.checks.iter().any(|c| {
            c.code == CheckCode::MaxQualityScoreDrop && c.status == CheckStatus::Passed
        })
    );

    // Matching row_ignore_columns evaluate score drops normally (and fail when duplicates drop uniqueness).
    let matching = score_policy
        .evaluate_against(&curr_ignored, &ReportSide::from_report(&base_ignored))
        .unwrap();
    assert_eq!(matching.verdict, Verdict::Fail);
    assert!(
        matching.checks.iter().any(|c| {
            c.code == CheckCode::MaxQualityScoreDrop && c.status == CheckStatus::Failed
        })
    );
    assert!(matching.checks.iter().any(|c| {
        c.code == CheckCode::MaxDimensionScoreDrop
            && c.dimension == Some(QualityDimension::Uniqueness)
            && c.status == CheckStatus::Failed
    }));

    // Flat summary baseline carries row_ignore_columns for score drop comparisons too.
    let flat_plain = ReportSide::from_summary_json(&base_plain.summary_json().unwrap()).unwrap();
    let flat_ignored =
        ReportSide::from_summary_json(&base_ignored.summary_json().unwrap()).unwrap();
    let flat_diff = score_policy
        .evaluate_against(&curr_ignored, &flat_plain)
        .unwrap();
    assert!(flat_diff.checks.iter().any(|c| {
        c.code == CheckCode::MaxDimensionScoreDrop
            && c.dimension == Some(QualityDimension::Uniqueness)
            && matches!(
                c.not_evaluated(),
                Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
            )
    }));
    let flat_same = score_policy
        .evaluate_against(&curr_ignored, &flat_ignored)
        .unwrap();
    assert_eq!(flat_same.verdict, Verdict::Fail);

    // Reloaded canonical JSON report keeps duplicate_rows and fails max_duplicate_rows(0).
    let reloaded_curr: ProfileReport =
        serde_json::from_str(&curr_ignored.to_json().unwrap()).unwrap();
    let reloaded_gate = QualityPolicy::new()
        .max_duplicate_rows(0)
        .evaluate(&reloaded_curr)
        .unwrap();
    assert_eq!(reloaded_gate.verdict, Verdict::Fail);
    assert_eq!(
        reloaded_gate.checks[0].observed,
        Some(MetricValue::Count(10))
    );
}

#[test]
fn replace_load_with_dlt_columns_across_routes() {
    let base_rows = dlt_rows(500, "0001");
    let replaced_rows = dlt_rows(500, "0002");

    let mut reordered_rows = dlt_rows(500, "0003");
    reordered_rows.reverse();

    let mut changed_rows = dlt_rows(500, "0004");
    changed_rows[250].amount += 1;

    let mut swapped_rows = dlt_rows(500, "0005");
    let first_city = swapped_rows[0].city;
    swapped_rows[0].city = swapped_rows[1].city;
    swapped_rows[1].city = first_city;

    let mut wrong = Vec::new();
    let mut shared_fp: Option<String> = None;

    for route in all_routes() {
        // Without ignoring loader columns, a replace load passes as changed.
        let plain_base = profile_route(route, &base_rows, "2026-01-01", &[], None).unwrap();
        let plain_next = profile_route(route, &replaced_rows, "2026-03-24", &[], None).unwrap();
        let plain_gate = evaluate_unchanged(&plain_next, &plain_base, 30);
        if plain_gate.verdict != Verdict::Pass {
            wrong.push(format!("{route}/plain: got {:?}", plain_gate.verdict));
        }

        // With both loader columns ignored (unsorted + duplicate input), replace load fails.
        let ignore = ["_dlt_load_id", "_dlt_id", "_dlt_load_id"];
        let base = profile_route(route, &base_rows, "2026-01-01", &ignore, None).unwrap();
        let expected_ignored = vec!["_dlt_id".to_string(), "_dlt_load_id".to_string()];
        let recorded = base
            .analysis_settings
            .as_ref()
            .map(|s| s.row_ignore_columns.clone());
        if recorded.as_ref() != Some(&expected_ignored) {
            wrong.push(format!("{route}/settings: got {recorded:?}"));
        }
        let fp = base.row_fingerprint.clone();
        if fp.is_none() {
            wrong.push(format!("{route}/base_fp: missing"));
        } else if let Some(ref first) = shared_fp {
            if fp.as_ref() != Some(first) {
                wrong.push(format!("{route}/cross_route_fp: {fp:?} != {first:?}"));
            }
        } else {
            shared_fp = fp.clone();
        }

        for (case, rows, expected_verdict, expected_days, keeps_first) in [
            ("replace_same", &replaced_rows, Verdict::Fail, 82, true),
            ("reordered", &reordered_rows, Verdict::Fail, 82, true),
            ("changed_cell", &changed_rows, Verdict::Pass, 0, false),
            ("swapped_rows", &swapped_rows, Verdict::Pass, 0, false),
        ] {
            let current = profile_route(route, rows, "2026-03-24", &ignore, None).unwrap();
            let result = evaluate_unchanged(&current, &base, 30);
            let check = &result.checks[0];
            let promoted = current.for_promotion(&ReportSide::from_report(&base));
            let carried = promoted.content_seen.map(|s| s.first) == Some(day("2026-01-01"));
            if result.verdict != expected_verdict
                || check.code != CheckCode::MaxUnchangedDays
                || check.observed != Some(MetricValue::Days(expected_days))
                || carried != keeps_first
            {
                wrong.push(format!(
                    "{route}/{case}: verdict={:?} observed={:?} carried={carried}",
                    result.verdict, check.observed
                ));
            }
        }

        // Ignored columns stay in the report and in every other rule and metric.
        let replaced = profile_route(route, &replaced_rows, "2026-03-24", &ignore, None).unwrap();
        let has_dlt_cols = ["_dlt_load_id", "_dlt_id"].iter().all(|name| {
            replaced
                .column_profiles
                .iter()
                .any(|c| c.name == *name && c.fingerprint.is_some())
        });
        if !has_dlt_cols {
            wrong.push(format!("{route}/kept_in_report: missing dlt profiles"));
        }
        let other_rules = QualityPolicy::new()
            .forbid_value_changes(["_dlt_load_id"])
            .unique_columns(["_dlt_id"])
            .evaluate_against(&replaced, &ReportSide::from_report(&base))
            .unwrap();
        let value_change_failed = other_rules.checks.iter().any(|c| {
            c.code == CheckCode::ForbidValueChanges && c.status == dataprof::CheckStatus::Failed
        });
        let unique_passed = other_rules.checks.iter().any(|c| {
            c.code == CheckCode::UniqueColumn && c.status == dataprof::CheckStatus::Passed
        });
        if !value_change_failed || !unique_passed {
            wrong.push(format!("{route}/other_rules: {:?}", other_rules.checks));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn value_shapes_nested_late_duplicates_and_retyped_ignored_columns() {
    let mut wrong = Vec::new();

    // 1. All-null, text, date, and mixed slash-order ignored columns:
    //    must produce the same row_fingerprint and not suppress it.
    let csv_null = "id,val,meta\n1,a,\n2,b,\n";
    let csv_text = "id,val,meta\n1,a,run1\n2,b,run2\n";
    let csv_date = "id,val,meta\n1,a,2026-01-01\n2,b,2026-01-02\n";
    let csv_mixed_slash = "id,val,meta\n1,a,31/12/2024\n2,b,12/31/2024\n";
    let mut fps = Vec::new();
    for (label, body) in [
        ("all_null", csv_null),
        ("text", csv_text),
        ("date", csv_date),
        ("mixed_slash", csv_mixed_slash),
    ] {
        let report = Profiler::new()
            .content_digest(false)
            .reference_date(day("2026-01-01"))
            .row_ignore_columns(vec!["meta".into()])
            .analyze_bytes(body.as_bytes(), FileFormat::Csv, label)
            .unwrap();
        if report.row_fingerprint.is_none() {
            wrong.push(format!("scalar/{label}: row_fingerprint was withheld"));
        }
        fps.push((label, report));
    }
    for (label, report) in &fps[1..] {
        if report.row_fingerprint != fps[0].1.row_fingerprint {
            wrong.push(format!(
                "scalar/{label}: fp {:?} != {:?}",
                report.row_fingerprint, fps[0].1.row_fingerprint
            ));
        }
        let next = Profiler::new()
            .content_digest(false)
            .reference_date(day("2026-02-15"))
            .row_ignore_columns(vec!["meta".into()])
            .analyze_bytes(
                match *label {
                    "text" => csv_text,
                    "date" => csv_date,
                    _ => csv_mixed_slash,
                }
                .as_bytes(),
                FileFormat::Csv,
                label,
            )
            .unwrap();
        let gate = evaluate_unchanged(&next, &fps[0].1, 10);
        if gate.verdict != Verdict::Fail {
            wrong.push(format!("scalar/{label}/gate: {:?}", gate.checks));
        }
    }

    // 2. JSONL: nested container column (no column fingerprint) + late-appearing ignored column.
    let jsonl_nested_1 = "{\"id\":1,\"val\":\"a\",\"meta\":{\"run\":1}}\n{\"id\":2,\"val\":\"b\",\"meta\":{\"run\":2}}\n";
    let jsonl_nested_2 = "{\"id\":1,\"val\":\"a\"}\n{\"id\":2,\"val\":\"b\",\"meta\":{\"run\":99,\"tags\":[\"x\"]}}\n";
    let r1 = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            jsonl_nested_1.as_bytes(),
            FileFormat::Jsonl,
            "nested1.jsonl",
        )
        .unwrap();
    let r2 = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            jsonl_nested_2.as_bytes(),
            FileFormat::Jsonl,
            "nested2.jsonl",
        )
        .unwrap();
    if r1.row_fingerprint != fps[0].1.row_fingerprint || r2.row_fingerprint != r1.row_fingerprint {
        wrong.push(format!(
            "jsonl_nested_late: r1={:?} r2={:?} csv={:?}",
            r1.row_fingerprint, r2.row_fingerprint, fps[0].1.row_fingerprint
        ));
    }
    let nested_gate = evaluate_unchanged(&r2, &r1, 10);
    if nested_gate.verdict != Verdict::Fail {
        wrong.push(format!("jsonl_nested_late/gate: {:?}", nested_gate.checks));
    }

    // 3. Arrow nested struct column ignored -> row_fingerprint still recorded and matches CSV.
    #[cfg(feature = "arrow")]
    {
        use arrow::array::{Int64Array, StringArray, StructArray};
        use arrow::datatypes::{DataType, Field, Fields, Schema};
        let nested_fields = Fields::from(vec![Field::new("run", DataType::Int64, false)]);
        let make_nested_batch = |runs: [i64; 2]| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("val", DataType::Utf8, false),
                Field::new("meta", DataType::Struct(nested_fields.clone()), true),
            ]));
            let struct_arr = StructArray::new(
                nested_fields.clone(),
                vec![Arc::new(Int64Array::from_iter_values(runs))],
                None,
            );
            arrow::record_batch::RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from_iter_values([1, 2])),
                    Arc::new(StringArray::from_iter_values(["a", "b"])),
                    Arc::new(struct_arr),
                ],
            )
            .unwrap()
        };
        let b1 = make_nested_batch([1, 2]);
        let b2 = make_nested_batch([9, 10]);
        let a1 = Profiler::new()
            .reference_date(day("2026-01-01"))
            .row_ignore_columns(vec!["meta".into()])
            .analyze_batches(b1.schema(), [Ok::<_, DataProfilerError>(b1)], "nested_a1")
            .unwrap();
        let a2 = Profiler::new()
            .reference_date(day("2026-02-15"))
            .row_ignore_columns(vec!["meta".into()])
            .analyze_batches(b2.schema(), [Ok::<_, DataProfilerError>(b2)], "nested_a2")
            .unwrap();
        if a1.row_fingerprint != fps[0].1.row_fingerprint
            || a2.row_fingerprint != a1.row_fingerprint
        {
            wrong.push(format!(
                "arrow_nested: a1={:?} a2={:?} csv={:?}",
                a1.row_fingerprint, a2.row_fingerprint, fps[0].1.row_fingerprint
            ));
        }
        if evaluate_unchanged(&a2, &a1, 10).verdict != Verdict::Fail {
            wrong.push("arrow_nested: gate did not fail".into());
        }
    }

    // 4. Duplicate rows once ignored column is excluded:
    //    both row_fingerprint (multiplicity) and duplicate_rows leave `meta` out.
    let dup_a = "id,meta\n1,r1\n1,r2\n2,r3\n";
    let dup_b = "id,meta\n2,r9\n1,r8\n1,r7\n";
    let dup_c = "id,meta\n1,r1\n2,r2\n2,r3\n";
    let ra = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_a.as_bytes(), FileFormat::Csv, "dup_a")
        .unwrap();
    let rb = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_b.as_bytes(), FileFormat::Csv, "dup_b")
        .unwrap();
    let rc = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_c.as_bytes(), FileFormat::Csv, "dup_c")
        .unwrap();
    if ra.row_fingerprint != rb.row_fingerprint || ra.row_fingerprint == rc.row_fingerprint {
        wrong.push(format!(
            "duplicates: a={:?} b={:?} c={:?}",
            ra.row_fingerprint, rb.row_fingerprint, rc.row_fingerprint
        ));
    }
    if duplicate_rows_of(&ra) != Some(1) {
        wrong.push(format!(
            "duplicates: expected duplicate_rows=1, got {:?}",
            duplicate_rows_of(&ra)
        ));
    }

    // 5. Retyped ignored column (Integer -> String): still unchanged.
    let typed_int = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(b"id,meta\n1,100\n2,200\n", FileFormat::Csv, "int")
        .unwrap();
    let typed_str = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .row_ignore_columns(vec!["meta".into()])
        .analyze_bytes(b"id,meta\n1,run_a\n2,run_b\n", FileFormat::Csv, "str")
        .unwrap();
    if evaluate_unchanged(&typed_str, &typed_int, 10).verdict != Verdict::Fail {
        wrong.push("retyped_ignored: expected Fail (unchanged)".into());
    }

    // 6. Added / removed ignored column (crafted report with matching ignored list):
    //    column set itself differs -> Changed (Pass).
    let mut removed_doc = serde_json::to_value(&typed_str).unwrap();
    removed_doc["column_profiles"]
        .as_array_mut()
        .unwrap()
        .retain(|c| c["name"] != "meta");
    let removed_report: ProfileReport = serde_json::from_value(removed_doc).unwrap();
    if evaluate_unchanged(&removed_report, &typed_int, 10).verdict != Verdict::Pass {
        wrong.push("removed_ignored_col: expected Pass (changed)".into());
    }
    if evaluate_unchanged(&typed_str, &removed_report, 10).verdict != Verdict::Pass {
        wrong.push("added_ignored_col: expected Pass (changed)".into());
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn different_ignored_sets_are_not_evaluated_unless_digest_matches() {
    let mut wrong = Vec::new();
    let base_csv = "id,val,_dlt_load_id,_dlt_id\n1,a,1,x1\n2,b,1,x2\n";
    let next_csv = "id,val,_dlt_load_id,_dlt_id\n1,a,2,y1\n2,b,2,y2\n";
    let changed_csv = "id,val,_dlt_load_id,_dlt_id\n1,CHANGED,2,y1\n2,b,2,y2\n";

    let profile = |body: &str, on: &str, ignore: &[&str], digest: bool| {
        let mut p = Profiler::new()
            .content_digest(digest)
            .reference_date(day(on));
        if !ignore.is_empty() {
            p = p.row_ignore_columns(ignore.iter().map(|s| s.to_string()).collect());
        }
        p.analyze_bytes(body.as_bytes().to_vec(), FileFormat::Csv, "t.csv")
            .unwrap()
    };

    for (label, b_ignore, c_ignore, c_body) in [
        (
            "none_vs_one_unchanged",
            &[][..],
            &["_dlt_load_id"][..],
            next_csv,
        ),
        (
            "none_vs_one_changed",
            &[][..],
            &["_dlt_load_id"][..],
            changed_csv,
        ),
        (
            "disjoint_sets",
            &["_dlt_id"][..],
            &["_dlt_load_id"][..],
            next_csv,
        ),
        (
            "subset_vs_superset",
            &["_dlt_id"][..],
            &["_dlt_id", "_dlt_load_id"][..],
            next_csv,
        ),
    ] {
        let base = profile(base_csv, "2026-01-01", b_ignore, false);
        let curr = profile(c_body, "2026-03-01", c_ignore, false);
        let gate = evaluate_unchanged(&curr, &base, 10);
        let check = &gate.checks[0];
        let is_setting_changed = matches!(
            check.not_evaluated(),
            Some(NotEvaluated::SettingChanged { setting, .. })
                if setting == "row_ignore_columns"
        );
        if gate.verdict != Verdict::Inconclusive || !is_setting_changed {
            wrong.push(format!(
                "{label}: verdict={:?} check={check:?}",
                gate.verdict
            ));
        }
    }

    // Equal content_sha256 still settles unchanged content before the ignored-set check.
    let base_digested = profile(base_csv, "2026-01-01", &[], true);
    let same_digested = profile(base_csv, "2026-03-01", &["_dlt_load_id"], true);
    let gate = evaluate_unchanged(&same_digested, &base_digested, 10);
    if gate.verdict != Verdict::Fail {
        wrong.push(format!("equal_digest: got {:?}", gate.checks));
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

/// Ignoring a column says nothing about its past. When it is compared again,
/// equal bytes prove the content only since the baseline's own scan.
#[test]
fn a_column_compared_again_does_not_inherit_the_older_history() {
    let profile = |body: &str, on: &str, ignore: &[&str]| {
        Profiler::new()
            .reference_date(day(on))
            .row_ignore_columns(ignore.iter().map(|s| s.to_string()).collect())
            .analyze_bytes(body.as_bytes().to_vec(), FileFormat::Csv, "t.csv")
            .unwrap()
    };
    let (old, new) = ("id,val,note\n1,a,x\n2,b,y\n", "id,val,note\n1,a,z\n2,b,y\n");
    // `note` changed on 1 March, unseen by a baseline that ignores it.
    let january = profile(old, "2026-01-01", &["note"]);
    let march =
        profile(new, "2026-03-01", &["note"]).for_promotion(&ReportSide::from_report(&january));
    assert_eq!(march.content_seen.unwrap().first, day("2026-01-01"));

    for (ignore, since, verdict) in [
        (&["note"][..], "2026-01-01", Verdict::Fail),
        (&["note", "val"][..], "2026-01-01", Verdict::Fail),
        (&[][..], "2026-03-01", Verdict::Pass),
        (&["val"][..], "2026-03-01", Verdict::Pass),
    ] {
        let current = profile(new, "2026-03-11", ignore);
        assert_eq!(
            evaluate_unchanged(&current, &march, 30).verdict,
            verdict,
            "{ignore:?}"
        );
        let promoted = current.for_promotion(&ReportSide::from_report(&march));
        assert_eq!(
            promoted.content_seen.unwrap().first,
            day(since),
            "{ignore:?}"
        );
    }
}

#[test]
fn unknown_or_all_ignored_columns_are_refused() {
    let rows = dlt_rows(5, "0001");
    let mut wrong = Vec::new();
    for route in all_routes() {
        let missing = profile_route(route, &rows, "2026-01-01", &["no_such_col"], None);
        if missing.is_ok() {
            wrong.push(format!("{route}/missing: accepted unknown column"));
        }
        let all = profile_route(
            route,
            &rows,
            "2026-01-01",
            &["id", "city", "amount", "_dlt_load_id", "_dlt_id"],
            None,
        );
        if all.is_ok() {
            wrong.push(format!("{route}/all: accepted ignoring every column"));
        }
    }

    // Empty JSON array has no columns, so naming any ignored column is an error.
    let empty_json = Profiler::new()
        .row_ignore_columns(vec!["id".into()])
        .analyze_bytes(b"[]", FileFormat::Json, "empty.json");
    if empty_json.is_ok() {
        wrong.push("empty_json: accepted unknown column".into());
    }

    let base = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .analyze_bytes(b"a\n1\n2\n", FileFormat::Csv, "one.csv")
        .unwrap();
    // Direct ReportAssembler with every column ignored must withhold row_fingerprint.
    let options = dataprof::AnalysisOptions::default().with_row_ignore_columns(vec!["a".into()]);
    let assembled = dataprof_runtime::ReportAssembler::new(
        base.data_source.clone(),
        ExecutionMetadata::new(2, 1, 1),
    )
    .columns(base.column_profiles.clone())
    .with_analysis_options(&options)
    .with_row_fingerprint(Some("00000000000000000000000000000001".into()))
    .build();
    if assembled.row_fingerprint.is_some() {
        wrong.push("assembler_all_ignored: kept row_fingerprint".into());
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn scans_projection_partial_and_threads() {
    let rows = dlt_rows(10, "0001");
    let mut wrong = Vec::new();

    // Projection with columns= that drops an ignored column succeeds on every route,
    // withholds row_fingerprint, and still rejects unknown ignored names.
    for route in all_routes() {
        let projected = profile_route(
            route,
            &rows,
            "2026-01-01",
            &["_dlt_load_id", "_dlt_id"],
            Some(vec!["id".into(), "city".into()]),
        );
        match projected {
            Ok(report) => {
                let names: Vec<&str> = report
                    .column_profiles
                    .iter()
                    .map(|c| c.name.as_str())
                    .collect();
                if names != ["id", "city"] || report.row_fingerprint.is_some() {
                    wrong.push(format!(
                        "{route}/projection: names={names:?} fp={:?}",
                        report.row_fingerprint
                    ));
                }
            }
            Err(err) => wrong.push(format!("{route}/projection: unexpected err {err}")),
        }

        let bad_proj = profile_route(
            route,
            &rows,
            "2026-01-01",
            &["absent_col"],
            Some(vec!["id".into()]),
        );
        if bad_proj.is_ok() {
            wrong.push(format!(
                "{route}/projection_unknown: accepted absent column"
            ));
        }
    }

    // Partial scan withholds row_fingerprint and gives EvidenceIncomplete.
    let csv = rows_to_csv(&rows);
    let partial = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .row_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
        .stop_when(StopCondition::MaxRows(5))
        .analyze_bytes(csv.into_bytes(), FileFormat::Csv, "partial.csv")
        .unwrap();
    let full = profile_route(
        "csv_bytes",
        &rows,
        "2026-01-01",
        &["_dlt_load_id", "_dlt_id"],
        None,
    )
    .unwrap();
    if partial.row_fingerprint.is_some() {
        wrong.push("partial: row_fingerprint should be None".into());
    }
    let partial_gate = evaluate_unchanged(&partial, &full, 10);
    if !matches!(
        partial_gate.checks[0].not_evaluated(),
        Some(NotEvaluated::EvidenceIncomplete { .. })
    ) {
        wrong.push(format!("partial/gate: {:?}", partial_gate.checks));
    }

    // Single-threaded vs multi-threaded (>= 6000 cells to exceed CELLS_PER_THREAD=4096).
    let big_rows = dlt_rows(1500, "0001");
    let big_csv = rows_to_csv(&big_rows);
    let t1_csv = Profiler::new()
        .threads(1)
        .row_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
        .analyze_bytes(big_csv.as_bytes().to_vec(), FileFormat::Csv, "big.csv")
        .unwrap();
    let t4_csv = Profiler::new()
        .threads(4)
        .row_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
        .analyze_bytes(big_csv.into_bytes(), FileFormat::Csv, "big.csv")
        .unwrap();
    if t1_csv.row_fingerprint.is_none() || t1_csv.row_fingerprint != t4_csv.row_fingerprint {
        wrong.push(format!(
            "threads/csv: t1={:?} t4={:?}",
            t1_csv.row_fingerprint, t4_csv.row_fingerprint
        ));
    }

    #[cfg(feature = "arrow")]
    {
        let batch = rows_to_batch(&big_rows);
        let t1_arrow = Profiler::new()
            .threads(1)
            .row_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
            .analyze_batches(
                batch.schema(),
                [Ok::<_, DataProfilerError>(batch.clone())],
                "big_arrow",
            )
            .unwrap();
        let t4_arrow = Profiler::new()
            .threads(4)
            .row_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
            .analyze_batches(
                batch.schema(),
                [Ok::<_, DataProfilerError>(batch)],
                "big_arrow",
            )
            .unwrap();
        if t1_arrow.row_fingerprint != t1_csv.row_fingerprint
            || t4_arrow.row_fingerprint != t1_csv.row_fingerprint
        {
            wrong.push(format!(
                "threads/arrow: t1={:?} t4={:?} csv={:?}",
                t1_arrow.row_fingerprint, t4_arrow.row_fingerprint, t1_csv.row_fingerprint
            ));
        }
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn report_forms_legacy_compatibility_and_default_stability() {
    let base_rows = dlt_rows(5, "0001");
    let next_rows = dlt_rows(5, "0002");

    // Default and empty list omit the field everywhere.
    let default_report = profile_route("csv_bytes", &base_rows, "2026-01-01", &[], None).unwrap();
    let empty_opt = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .row_ignore_columns(Vec::new())
        .analyze_bytes(
            rows_to_csv(&base_rows).into_bytes(),
            FileFormat::Csv,
            "dlt.csv",
        )
        .unwrap();
    let default_json = serde_json::to_value(&default_report).unwrap();
    let empty_json = serde_json::to_value(&empty_opt).unwrap();
    assert!(
        default_json["analysis_settings"]
            .get("row_ignore_columns")
            .is_none()
    );
    assert!(
        empty_json["analysis_settings"]
            .get("row_ignore_columns")
            .is_none()
    );
    assert_eq!(
        default_json["analysis_settings"],
        empty_json["analysis_settings"]
    );
    let default_delta =
        serde_json::to_value(ReportDelta::between(&default_report, &empty_opt)).unwrap();
    assert!(
        default_delta["configuration"]
            .get("row_ignore_columns")
            .is_none()
    );

    // Canonical document and flat summary round-trip.
    let ignored_base = profile_route(
        "csv_bytes",
        &base_rows,
        "2026-01-01",
        &["_dlt_load_id", "_dlt_id"],
        None,
    )
    .unwrap();
    let ignored_next = profile_route(
        "csv_bytes",
        &next_rows,
        "2026-03-24",
        &["_dlt_id", "_dlt_load_id"],
        None,
    )
    .unwrap();

    let reloaded: ProfileReport = serde_json::from_str(&ignored_base.to_json().unwrap()).unwrap();
    assert_eq!(
        reloaded
            .analysis_settings
            .as_ref()
            .unwrap()
            .row_ignore_columns,
        vec!["_dlt_id".to_string(), "_dlt_load_id".to_string()]
    );
    assert_eq!(
        evaluate_unchanged(&ignored_next, &reloaded, 30).verdict,
        Verdict::Fail
    );

    let flat = FlatSummary::from_json(&ignored_base.summary_json().unwrap()).unwrap();
    assert_eq!(
        flat.analysis_settings.as_ref().unwrap().row_ignore_columns,
        vec!["_dlt_id".to_string(), "_dlt_load_id".to_string()]
    );
    let flat_side = ReportSide::from_flat_summary(&flat);
    // Flat summary carries no content_seen, so unchanged gives NotInBaseline (confirming it matched!).
    let flat_gate = QualityPolicy::new()
        .max_unchanged_days(30)
        .evaluate_against(&ignored_next, &flat_side)
        .unwrap();
    assert_eq!(
        flat_gate.checks[0].not_evaluated(),
        Some(&NotEvaluated::NotInBaseline)
    );

    // Flat summary with different ignored set gives SettingChanged, not NotInBaseline.
    let flat_default = FlatSummary::from_json(&default_report.summary_json().unwrap()).unwrap();
    let flat_default_side = ReportSide::from_flat_summary(&flat_default);
    let diff_gate = QualityPolicy::new()
        .max_unchanged_days(30)
        .evaluate_against(&ignored_next, &flat_default_side)
        .unwrap();
    assert!(matches!(
        diff_gate.checks[0].not_evaluated(),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
    ));

    // Older report without analysis_settings compares as ignoring nothing.
    let mut legacy_doc = serde_json::to_value(&default_report).unwrap();
    legacy_doc
        .as_object_mut()
        .unwrap()
        .remove("analysis_settings");
    let legacy_report: ProfileReport = serde_json::from_value(legacy_doc).unwrap();
    let legacy_vs_ignored = evaluate_unchanged(&ignored_next, &legacy_report, 30);
    assert!(matches!(
        legacy_vs_ignored.checks[0].not_evaluated(),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
    ));
    let legacy_uniqueness = QualityPolicy::new()
        .max_dimension_score_drop(QualityDimension::Uniqueness, 0.0)
        .evaluate_against(&ignored_next, &ReportSide::from_report(&legacy_report))
        .unwrap();
    assert!(matches!(
        legacy_uniqueness.checks[0].not_evaluated(),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "row_ignore_columns"
    ));

    // Validate against committed JSON schemas.
    let report_schema: Value = serde_json::from_str(include_str!(
        "../../docs/schema/profile-report.v1.schema.json"
    ))
    .unwrap();
    let gate_schema: Value =
        serde_json::from_str(include_str!("../../docs/schema/gate-result.v1.schema.json")).unwrap();
    let report_val = jsonschema::draft202012::options()
        .build(&report_schema)
        .unwrap();
    let gate_val = jsonschema::draft202012::options()
        .build(&gate_schema)
        .unwrap();
    assert!(report_val.is_valid(&serde_json::to_value(&ignored_base).unwrap()));
    assert!(
        report_val.is_valid(&serde_json::from_str(&ignored_base.summary_json().unwrap()).unwrap())
    );
    assert!(gate_val.is_valid(&serde_json::to_value(&legacy_vs_ignored).unwrap()));
}
