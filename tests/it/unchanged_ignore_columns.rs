//! Exclude named columns from the whole-row comparison for `max_unchanged_days` (#1661).

use std::io::{Cursor, Write};
use std::sync::Arc;

use dataprof::{
    CheckCode, DataProfilerError, DataSource, ExecutionMetadata, FileFormat, MetricValue,
    NaiveDate, NotEvaluated, ProfileReport, Profiler, QualityPolicy, ReportDelta, ReportSide,
    StopCondition, Verdict,
};
use dataprof_core::ingested::IngestedCell;
use dataprof_runtime::flat_summary::FlatSummary;
use serde_json::{Value, json};

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn evaluate(current: &ProfileReport, baseline: &ProfileReport, days: u32) -> dataprof::GateResult {
    QualityPolicy::new()
        .max_unchanged_days(days)
        .evaluate_against(current, &ReportSide::from_report(baseline))
        .unwrap()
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

fn profile_route(
    route: &str,
    rows: &[Row],
    on: &str,
    ignore: &[&str],
    columns: Option<Vec<String>>,
) -> Result<ProfileReport, dataprof::DataProfilerError> {
    let mut profiler = Profiler::new().reference_date(day(on));
    if !ignore.is_empty() {
        profiler =
            profiler.unchanged_ignore_columns(ignore.iter().map(|s| s.to_string()).collect());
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
        let plain_gate = evaluate(&plain_next, &plain_base, 30);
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
            .map(|s| s.unchanged_ignore_columns.clone());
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
            let result = evaluate(&current, &base, 30);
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
            .unchanged_ignore_columns(vec!["meta".into()])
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
            .unchanged_ignore_columns(vec!["meta".into()])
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
        let gate = evaluate(&next, &fps[0].1, 10);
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
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(
            jsonl_nested_1.as_bytes(),
            FileFormat::Jsonl,
            "nested1.jsonl",
        )
        .unwrap();
    let r2 = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .unchanged_ignore_columns(vec!["meta".into()])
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
    let nested_gate = evaluate(&r2, &r1, 10);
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
            .unchanged_ignore_columns(vec!["meta".into()])
            .analyze_batches(b1.schema(), [Ok::<_, DataProfilerError>(b1)], "nested_a1")
            .unwrap();
        let a2 = Profiler::new()
            .reference_date(day("2026-02-15"))
            .unchanged_ignore_columns(vec!["meta".into()])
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
        if evaluate(&a2, &a1, 10).verdict != Verdict::Fail {
            wrong.push("arrow_nested: gate did not fail".into());
        }
    }

    // 4. Duplicate rows once ignored column is excluded:
    //    row_fingerprint tracks multiplicity, while duplicate_rows still sees distinct rows.
    let dup_a = "id,meta\n1,r1\n1,r2\n2,r3\n";
    let dup_b = "id,meta\n2,r9\n1,r8\n1,r7\n";
    let dup_c = "id,meta\n1,r1\n2,r2\n2,r3\n";
    let ra = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_a.as_bytes(), FileFormat::Csv, "dup_a")
        .unwrap();
    let rb = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_b.as_bytes(), FileFormat::Csv, "dup_b")
        .unwrap();
    let rc = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(dup_c.as_bytes(), FileFormat::Csv, "dup_c")
        .unwrap();
    if ra.row_fingerprint != rb.row_fingerprint || ra.row_fingerprint == rc.row_fingerprint {
        wrong.push(format!(
            "duplicates: a={:?} b={:?} c={:?}",
            ra.row_fingerprint, rb.row_fingerprint, rc.row_fingerprint
        ));
    }
    let dup_rows_count = ra
        .quality
        .as_ref()
        .and_then(|q| q.metrics.uniqueness.as_ref())
        .map(|u| u.duplicate_rows);
    if dup_rows_count != Some(0) {
        wrong.push(format!(
            "duplicates: duplicate_rows changed to {dup_rows_count:?}"
        ));
    }

    // 5. Retyped ignored column (Integer -> String): still unchanged.
    let typed_int = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-01-01"))
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(b"id,meta\n1,100\n2,200\n", FileFormat::Csv, "int")
        .unwrap();
    let typed_str = Profiler::new()
        .content_digest(false)
        .reference_date(day("2026-02-15"))
        .unchanged_ignore_columns(vec!["meta".into()])
        .analyze_bytes(b"id,meta\n1,run_a\n2,run_b\n", FileFormat::Csv, "str")
        .unwrap();
    if evaluate(&typed_str, &typed_int, 10).verdict != Verdict::Fail {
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
    if evaluate(&removed_report, &typed_int, 10).verdict != Verdict::Pass {
        wrong.push("removed_ignored_col: expected Pass (changed)".into());
    }
    if evaluate(&typed_str, &removed_report, 10).verdict != Verdict::Pass {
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
            p = p.unchanged_ignore_columns(ignore.iter().map(|s| s.to_string()).collect());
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
        let gate = evaluate(&curr, &base, 10);
        let check = &gate.checks[0];
        let is_setting_changed = matches!(
            check.not_evaluated(),
            Some(NotEvaluated::SettingChanged { setting, .. })
                if setting == "unchanged_ignore_columns"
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
    let gate = evaluate(&same_digested, &base_digested, 10);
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
            .unchanged_ignore_columns(ignore.iter().map(|s| s.to_string()).collect())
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
            evaluate(&current, &march, 30).verdict,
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
        .unchanged_ignore_columns(vec!["id".into()])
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
    let options =
        dataprof::AnalysisOptions::default().with_unchanged_ignore_columns(vec!["a".into()]);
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
        .unchanged_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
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
    let partial_gate = evaluate(&partial, &full, 10);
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
        .unchanged_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
        .analyze_bytes(big_csv.as_bytes().to_vec(), FileFormat::Csv, "big.csv")
        .unwrap();
    let t4_csv = Profiler::new()
        .threads(4)
        .unchanged_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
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
            .unchanged_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
            .analyze_batches(
                batch.schema(),
                [Ok::<_, DataProfilerError>(batch.clone())],
                "big_arrow",
            )
            .unwrap();
        let t4_arrow = Profiler::new()
            .threads(4)
            .unchanged_ignore_columns(vec!["_dlt_load_id".into(), "_dlt_id".into()])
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
        .unchanged_ignore_columns(Vec::new())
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
            .get("unchanged_ignore_columns")
            .is_none()
    );
    assert!(
        empty_json["analysis_settings"]
            .get("unchanged_ignore_columns")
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
            .get("unchanged_ignore_columns")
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
            .unchanged_ignore_columns,
        vec!["_dlt_id".to_string(), "_dlt_load_id".to_string()]
    );
    assert_eq!(
        evaluate(&ignored_next, &reloaded, 30).verdict,
        Verdict::Fail
    );

    let flat = FlatSummary::from_json(&ignored_base.summary_json().unwrap()).unwrap();
    assert_eq!(
        flat.analysis_settings
            .as_ref()
            .unwrap()
            .unchanged_ignore_columns,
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
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "unchanged_ignore_columns"
    ));

    // Older report without analysis_settings compares as ignoring nothing.
    let mut legacy_doc = serde_json::to_value(&default_report).unwrap();
    legacy_doc
        .as_object_mut()
        .unwrap()
        .remove("analysis_settings");
    let legacy_report: ProfileReport = serde_json::from_value(legacy_doc).unwrap();
    let legacy_vs_ignored = evaluate(&ignored_next, &legacy_report, 30);
    assert!(matches!(
        legacy_vs_ignored.checks[0].not_evaluated(),
        Some(NotEvaluated::SettingChanged { setting, .. }) if setting == "unchanged_ignore_columns"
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
