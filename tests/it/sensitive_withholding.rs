//! Whole-table sensitivity withholding past `value_counts` limits, without
//! patterns, for `value_bounds`, groups, and composite keys (#1711).
//!
//! `python/tests/test_sensitive_withholding.py` is the Python twin covering
//! Python in-memory routes (`dict`, `records`, `pandas`, `polars`, Arrow table
//! and stream, Parquet/CSV/JSON/JSONL) and both report dialects.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::datatypes::{DataType as ArrowType, Field, Schema};
use arrow::record_batch::RecordBatch;
use dataprof::{
    AnalysisOptions, ColumnValueCounts, DataSource, ExecutionMetadata, FileFormat, MetricPack,
    NullValues, PolicyDocument, ProfileGroups, ProfileReport, Profiler, ReportSide, Verdict,
};
use dataprof_core::ingested::IngestedCell;
use dataprof_runtime::StreamingColumnCollection;
use dataprof_runtime::flat_summary::FlatSummary;
use dataprof_runtime::scan::FinishedEvidence;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use tempfile::{NamedTempFile, TempDir};

/// Build a valid 16-digit Visa Luhn card number `411111111111XXXC`.
fn valid_card(seq: u64) -> i64 {
    let prefix = 4_111_111_111_110_000_i64 + (seq as i64) * 10;
    let base = prefix / 10;
    let mut sum = 0i64;
    let mut n = base;
    let mut double = true;
    while n > 0 {
        let mut d = n % 10;
        if double {
            d *= 2;
            if d > 9 {
                d -= 9;
            }
        }
        sum += d;
        double = !double;
        n /= 10;
    }
    let check = (10 - (sum % 10)) % 10;
    base * 10 + check
}

fn write_temp(suffix: &str, contents: &str) -> NamedTempFile {
    let mut f = NamedTempFile::with_suffix(suffix).unwrap();
    f.write_all(contents.as_bytes()).unwrap();
    f.flush().unwrap();
    f
}

fn write_parquet_file(path: &std::path::Path, batch: &RecordBatch) {
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn email_rows() -> Vec<(String, String, String)> {
    let mut rows: Vec<(String, String, String)> = (0..70)
        .map(|i| {
            (
                "BIG".to_string(),
                format!("user{i}@corp.com"),
                format!("t{}", i % 4),
            )
        })
        .collect();
    for (idx, val) in ["ceo@example.com", "a", "b", "c"].into_iter().enumerate() {
        rows.push(("RARE".to_string(), val.to_string(), format!("t{idx}")));
    }
    rows
}

fn card_rows() -> Vec<(String, i64, i64)> {
    let mut rows: Vec<(String, i64, i64)> = (0..70)
        .map(|i| ("BIG".to_string(), valid_card(i), (i + 1) as i64))
        .collect();
    rows.push(("RARE".to_string(), valid_card(99), 71));
    rows.push(("RARE".to_string(), 1, 72));
    rows.push(("RARE".to_string(), 2, 73));
    rows.push(("RARE".to_string(), 3, 74));
    rows
}

fn email_batch(rows: &[(String, String, String)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", ArrowType::Utf8, false),
        Field::new("email", ArrowType::Utf8, false),
        Field::new("tag", ArrowType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.2.as_str()).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .unwrap()
}

fn card_batch(rows: &[(String, i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", ArrowType::Utf8, false),
        Field::new("cc", ArrowType::Int64, false),
        Field::new("amount", ArrowType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )) as ArrayRef,
        ],
    )
    .unwrap()
}

fn col<'a>(report: &'a ProfileReport, name: &str) -> &'a dataprof::ColumnProfile {
    report
        .column_profiles
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("missing column {name}"))
}

fn group_col<'a>(
    report: &'a ProfileReport,
    group_key: &str,
    col_name: &str,
) -> &'a dataprof::ColumnProfile {
    let Some(ProfileGroups::Complete { items, .. }) = &report.groups else {
        panic!("expected Complete groups, got {:?}", report.groups);
    };
    let group = items
        .iter()
        .find(|g| g.key.first().and_then(|k| k.as_deref()) == Some(group_key))
        .unwrap_or_else(|| panic!("missing group {group_key}"));
    group
        .column_profiles
        .iter()
        .find(|c| c.name == col_name)
        .unwrap_or_else(|| panic!("missing column {col_name} in group {group_key}"))
}

fn merged_email_report(
    rows: &[(String, String, String)],
    options: &AnalysisOptions,
    reverse: bool,
) -> ProfileReport {
    let headers = vec!["region".to_string(), "email".to_string(), "tag".to_string()];
    let split = 70;
    let parts = if reverse {
        [&rows[split..], &rows[..split]]
    } else {
        [&rows[..split], &rows[split..]]
    };
    let mut cols: Vec<StreamingColumnCollection> = parts
        .into_iter()
        .map(|slice| {
            let mut c = StreamingColumnCollection::from_options(options);
            c.init_columns(&headers);
            for (r, e, t) in slice {
                c.process_ingested_record(
                    &headers,
                    [
                        IngestedCell::present_text(r),
                        IngestedCell::present_text(e),
                        IngestedCell::present_text(t),
                    ],
                );
            }
            c
        })
        .collect();
    let second = cols.pop().unwrap();
    let mut first = cols.pop().unwrap();
    first.merge(second);
    let finished = first.finish_with_options(options).unwrap();
    FinishedEvidence::new(finished, options.include_quality()).report(
        DataSource::File {
            path: "merged.csv".to_string(),
            format: FileFormat::Csv,
            size_bytes: 0,
            modified_at: None,
            parquet_metadata: None,
            csv_metadata: None,
        },
        ExecutionMetadata::new(rows.len(), headers.len(), 1),
        options,
        None,
    )
}

#[test]
fn issue_1711_example_across_limits_routes_packs_and_threads() {
    let rows = email_rows();
    let csv_text = format!(
        "region,email,tag\n{}",
        rows.iter()
            .map(|(r, e, t)| format!("{r},{e},{t}\n"))
            .collect::<String>()
    );
    let jsonl_text: String = rows
        .iter()
        .map(|(r, e, t)| format!("{}\n", json!({"region": r, "email": e, "tag": t})))
        .collect();
    let json_text = format!(
        "[{}]",
        rows.iter()
            .map(|(r, e, t)| json!({"region": r, "email": e, "tag": t}).to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let csv_file = write_temp(".csv", &csv_text);
    let jsonl_file = write_temp(".jsonl", &jsonl_text);
    let json_file = write_temp(".json", &json_text);

    let full_batch = email_batch(&rows);
    let pq_dir = TempDir::new().unwrap();
    let pq_single = pq_dir.path().join("single.parquet");
    write_parquet_file(&pq_single, &full_batch);

    let pq_multi_dir = TempDir::new().unwrap();
    write_parquet_file(
        &pq_multi_dir.path().join("part0.parquet"),
        &email_batch(&rows[..70]),
    );
    write_parquet_file(
        &pq_multi_dir.path().join("part1.parquet"),
        &email_batch(&rows[70..]),
    );

    // Baseline for forbid_new_values where RARE only had plain values.
    let base_csv = "region,email,tag\nRARE,a,t0\nRARE,b,t1\nRARE,c,t2\n";
    let baseline = Profiler::new()
        .group_by("region")
        .value_counts_columns(["email", "tag"])
        .analyze_bytes(base_csv.as_bytes().to_vec(), FileFormat::Csv, "base.csv")
        .unwrap();
    let base_side = ReportSide::from_report(&baseline);

    let allowed_doc = PolicyDocument::from_json(
        json!({"groups": {"allowed_values": {"email": ["a", "b", "c"]}}}).to_string(),
    )
    .unwrap();
    let allowed_policy = allowed_doc.policy();
    let new_doc =
        PolicyDocument::from_json(json!({"groups": {"forbid_new_values": ["email"]}}).to_string())
            .unwrap();
    let new_policy = new_doc.policy();

    let mut wrong = Vec::new();
    let limits = [10usize, 64, 70, 74, 100];
    let pack_sets: &[(&str, Option<Vec<MetricPack>>)] = &[
        ("all", None),
        ("schema_only", Some(vec![MetricPack::Schema])),
        (
            "schema_stats",
            Some(vec![MetricPack::Schema, MetricPack::Statistics]),
        ),
    ];

    for &limit in &limits {
        for &(pack_label, ref packs) in pack_sets {
            for threads in [1usize, 3] {
                let vc_map =
                    BTreeMap::from([("email".to_string(), limit), ("tag".to_string(), limit)]);
                let build_profiler = || {
                    let mut p = Profiler::new()
                        .group_by("region")
                        .value_counts(vc_map.clone())
                        .threads(threads);
                    if let Some(ps) = packs {
                        p = p.metric_packs(ps.clone());
                    }
                    p
                };

                let mut options = AnalysisOptions::default()
                    .with_group_by(Some("region".to_string()))
                    .with_value_counts(vc_map.clone())
                    .with_threads(Some(threads));
                if let Some(ps) = packs {
                    options = options.with_metric_packs(Some(ps.clone()));
                }

                let routes: Vec<(&str, ProfileReport)> = vec![
                    (
                        "csv",
                        build_profiler().analyze_file(csv_file.path()).unwrap(),
                    ),
                    (
                        "jsonl",
                        build_profiler().analyze_file(jsonl_file.path()).unwrap(),
                    ),
                    (
                        "json",
                        build_profiler().analyze_file(json_file.path()).unwrap(),
                    ),
                    (
                        "parquet",
                        build_profiler().analyze_file(&pq_single).unwrap(),
                    ),
                    (
                        "parquet_dir",
                        build_profiler().analyze_file(pq_multi_dir.path()).unwrap(),
                    ),
                    (
                        "arrow_batches",
                        build_profiler()
                            .analyze_batches(
                                full_batch.schema(),
                                vec![Ok::<_, arrow::error::ArrowError>(full_batch.clone())],
                                "arrow",
                            )
                            .unwrap(),
                    ),
                    ("merged_fwd", merged_email_report(&rows, &options, false)),
                    ("merged_rev", merged_email_report(&rows, &options, true)),
                ];

                for (route, report) in routes {
                    let ctx = format!("{route} limit={limit} packs={pack_label} threads={threads}");

                    // 1. Whole table: exceeded stays exceeded when limit < 74; withheld when >= 74.
                    let table_vc = col(&report, "email").value_counts.as_ref();
                    let expected_table = if limit < 74 {
                        ColumnValueCounts::exceeded(limit)
                    } else {
                        ColumnValueCounts::withheld(limit, "Email")
                    };
                    if table_vc != Some(&expected_table) {
                        wrong.push(format!(
                            "{ctx}: table email vc={table_vc:?}, expected {expected_table:?}"
                        ));
                    }

                    // 2. Group RARE: ALWAYS withheld, never Complete.
                    let rare_vc = group_col(&report, "RARE", "email").value_counts.as_ref();
                    if rare_vc != Some(&ColumnValueCounts::withheld(limit, "Email")) {
                        wrong.push(format!("{ctx}: RARE email vc={rare_vc:?}"));
                    }

                    // 3. Group BIG: withheld when >= 70, exceeded when < 70; never lists values.
                    let big_vc = group_col(&report, "BIG", "email").value_counts.as_ref();
                    let expected_big = if limit < 70 {
                        ColumnValueCounts::exceeded(limit)
                    } else {
                        ColumnValueCounts::withheld(limit, "Email")
                    };
                    if big_vc != Some(&expected_big) {
                        wrong.push(format!(
                            "{ctx}: BIG email vc={big_vc:?}, expected {expected_big:?}"
                        ));
                    }

                    // 4. Non-sensitive column keeps complete counts everywhere.
                    if !matches!(
                        col(&report, "tag").value_counts,
                        Some(ColumnValueCounts::Complete { .. })
                    ) {
                        wrong.push(format!("{ctx}: table tag not Complete"));
                    }
                    if !matches!(
                        group_col(&report, "RARE", "tag").value_counts,
                        Some(ColumnValueCounts::Complete { .. })
                    ) {
                        wrong.push(format!("{ctx}: RARE tag not Complete"));
                    }

                    // 5. Patterns remain None when patterns pack was not requested.
                    let patterns_requested = packs
                        .as_ref()
                        .is_none_or(|ps| ps.contains(&MetricPack::Patterns));
                    if col(&report, "email").patterns.is_some() != patterns_requested {
                        wrong.push(format!(
                            "{ctx}: patterns presence mismatch (expected {patterns_requested})"
                        ));
                    }

                    // 6. Both report dialects and reloaded reports contain no leaked email.
                    let canonical = report.to_json().unwrap();
                    let reloaded: ProfileReport = serde_json::from_str(&canonical).unwrap();
                    let summary = report.summary_json().unwrap();
                    let reloaded_summary = FlatSummary::from_json(&summary).unwrap();
                    let reloaded_summary_dbg = format!("{reloaded_summary:?}");

                    // 7. Gate messages and unexpected_values never leak sensitive values.
                    let gate_allowed = allowed_policy.evaluate(&report).unwrap();
                    let gate_new = new_policy.evaluate_against(&report, &base_side).unwrap();
                    let rare_allowed = gate_allowed
                        .checks
                        .iter()
                        .find(|c| c.group.as_deref() == Some(&[Some("RARE".to_string())][..]))
                        .expect("RARE allowed_values check");
                    if !matches!(rare_allowed.status, dataprof::CheckStatus::NotEvaluated(_)) {
                        wrong.push(format!(
                            "{ctx}: RARE allowed_values status={:?}",
                            rare_allowed.status
                        ));
                    }
                    if limit >= 70 && gate_allowed.verdict != Verdict::Inconclusive {
                        wrong.push(format!(
                            "{ctx}: allowed_values verdict={:?}",
                            gate_allowed.verdict
                        ));
                    }
                    if gate_new.verdict != Verdict::Inconclusive {
                        wrong.push(format!(
                            "{ctx}: forbid_new_values verdict={:?}",
                            gate_new.verdict
                        ));
                    }
                    let gate_text = format!(
                        "{} {}",
                        serde_json::to_string(&gate_allowed).unwrap(),
                        serde_json::to_string(&gate_new).unwrap()
                    );

                    for (surface, text) in [
                        ("canonical", canonical.as_str()),
                        ("reloaded", &reloaded.to_json().unwrap()),
                        ("summary", summary.as_str()),
                        ("reloaded_summary", reloaded_summary_dbg.as_str()),
                        ("gate", gate_text.as_str()),
                    ] {
                        for needle in ["ceo@example.com", "user0@corp.com", "user69@corp.com"] {
                            if text.contains(needle) {
                                wrong.push(format!("{ctx}: {needle} leaked in {surface}"));
                            }
                        }
                    }
                }
            }
        }
    }

    assert!(
        wrong.is_empty(),
        "failures ({}):\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn value_bounds_independent_of_value_counts_and_packs() {
    let rows = card_rows();
    let csv_text = format!(
        "region,cc,amount\n{}",
        rows.iter()
            .map(|(r, c, a)| format!("{r},{c},{a}\n"))
            .collect::<String>()
    );
    let jsonl_text: String = rows
        .iter()
        .map(|(r, c, a)| format!("{}\n", json!({"region": r, "cc": c, "amount": a})))
        .collect();
    let json_text = format!(
        "[{}]",
        rows.iter()
            .map(|(r, c, a)| json!({"region": r, "cc": c, "amount": a}).to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    let csv_file = write_temp(".csv", &csv_text);
    let jsonl_file = write_temp(".jsonl", &jsonl_text);
    let json_file = write_temp(".json", &json_text);

    let full_batch = card_batch(&rows);
    let pq_dir = TempDir::new().unwrap();
    let pq_single = pq_dir.path().join("cards.parquet");
    write_parquet_file(&pq_single, &full_batch);

    let pq_multi_dir = TempDir::new().unwrap();
    write_parquet_file(
        &pq_multi_dir.path().join("p0.parquet"),
        &card_batch(&rows[..70]),
    );
    write_parquet_file(
        &pq_multi_dir.path().join("p1.parquet"),
        &card_batch(&rows[70..]),
    );

    let bounds = BTreeMap::from([
        ("cc".to_string(), (Some(123_456.75), None)),
        ("amount".to_string(), (Some(50.0), None)),
    ]);

    #[derive(Clone, Copy)]
    enum Mode {
        BoundsOnly,
        BoundsAndGroupBy,
        BoundsVcExceeded,
        BoundsVcEqual,
        BoundsVcAbove,
        GroupBoundsOnly,
    }
    let modes = [
        ("bounds_only", Mode::BoundsOnly),
        ("bounds_groupby", Mode::BoundsAndGroupBy),
        ("bounds_vc_64", Mode::BoundsVcExceeded),
        ("bounds_vc_74", Mode::BoundsVcEqual),
        ("bounds_vc_100", Mode::BoundsVcAbove),
        ("group_bounds_only", Mode::GroupBoundsOnly),
    ];
    let pack_sets: &[(&str, Option<Vec<MetricPack>>)] = &[
        ("all", None),
        (
            "no_patterns",
            Some(vec![MetricPack::Schema, MetricPack::Statistics]),
        ),
    ];

    let mut wrong = Vec::new();
    for (mode_label, mode) in modes {
        for &(pack_label, ref packs) in pack_sets {
            let build_profiler = || {
                let mut p = Profiler::new();
                if let Some(ps) = packs {
                    p = p.metric_packs(ps.clone());
                }
                match mode {
                    Mode::BoundsOnly => p.value_bounds(bounds.clone()),
                    Mode::BoundsAndGroupBy => p.group_by("region").value_bounds(bounds.clone()),
                    Mode::BoundsVcExceeded => p
                        .group_by("region")
                        .value_bounds(bounds.clone())
                        .value_counts(BTreeMap::from([("cc".to_string(), 64)])),
                    Mode::BoundsVcEqual => p
                        .group_by("region")
                        .value_bounds(bounds.clone())
                        .value_counts(BTreeMap::from([("cc".to_string(), 74)])),
                    Mode::BoundsVcAbove => p
                        .group_by("region")
                        .value_bounds(bounds.clone())
                        .value_counts(BTreeMap::from([("cc".to_string(), 100)])),
                    Mode::GroupBoundsOnly => {
                        p.group_by("region").group_value_bounds(bounds.clone())
                    }
                }
            };

            let routes: Vec<(&str, ProfileReport)> = vec![
                (
                    "csv",
                    build_profiler().analyze_file(csv_file.path()).unwrap(),
                ),
                (
                    "jsonl",
                    build_profiler().analyze_file(jsonl_file.path()).unwrap(),
                ),
                (
                    "json",
                    build_profiler().analyze_file(json_file.path()).unwrap(),
                ),
                (
                    "parquet",
                    build_profiler().analyze_file(&pq_single).unwrap(),
                ),
                (
                    "parquet_dir",
                    build_profiler().analyze_file(pq_multi_dir.path()).unwrap(),
                ),
                (
                    "arrow",
                    build_profiler()
                        .analyze_batches(
                            full_batch.schema(),
                            vec![Ok::<_, arrow::error::ArrowError>(full_batch.clone())],
                            "cards",
                        )
                        .unwrap(),
                ),
            ];

            for (route, report) in routes {
                let ctx = format!("{route} {mode_label} {pack_label}");
                if col(&report, "cc").value_bounds.is_some() {
                    wrong.push(format!("{ctx}: whole-table cc value_bounds was published"));
                }
                if !matches!(mode, Mode::GroupBoundsOnly)
                    && col(&report, "amount").value_bounds.is_none()
                {
                    wrong.push(format!("{ctx}: non-sensitive amount lost value_bounds"));
                }
                if !matches!(mode, Mode::BoundsOnly) {
                    for grp in ["BIG", "RARE"] {
                        if group_col(&report, grp, "cc").value_bounds.is_some() {
                            wrong.push(format!("{ctx}: group {grp} cc value_bounds published"));
                        }
                        if group_col(&report, grp, "amount").value_bounds.is_none() {
                            wrong.push(format!("{ctx}: group {grp} amount lost value_bounds"));
                        }
                    }
                }
                let canonical = report.to_json().unwrap();
                let summary = report.summary_json().unwrap();
                if canonical.contains("123456.75") || summary.contains("123456.75") {
                    wrong.push(format!("{ctx}: sensitive bound 123456.75 leaked"));
                }
            }
        }
    }

    assert!(
        wrong.is_empty(),
        "failures ({}):\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn composite_key_samples_withheld_past_limit_and_across_merges() {
    let mut rows: Vec<(String, String, String)> = (0..70)
        .map(|i| ("BIG".to_string(), format!("u{i}@corp.com"), format!("k{i}")))
        .collect();
    // Repeated key holds non-email value so only whole-table sensitivity decides it.
    rows.push(("RARE".to_string(), "plain".to_string(), "dup".to_string()));
    rows.push(("RARE".to_string(), "plain".to_string(), "dup".to_string()));

    let csv_text = format!(
        "region,email,tag\n{}",
        rows.iter()
            .map(|(r, e, t)| format!("{r},{e},{t}\n"))
            .collect::<String>()
    );
    let batch = email_batch(&rows);

    let mut wrong = Vec::new();
    for &(pack_label, ref packs) in &[
        ("all", None),
        ("schema_only", Some(vec![MetricPack::Schema])),
    ] {
        for vc_limit in [None, Some(64usize), Some(100)] {
            let mut options = AnalysisOptions::default().with_unique_keys(vec![
                vec!["region".to_string(), "email".to_string()],
                vec!["region".to_string(), "tag".to_string()],
            ]);
            if let Some(limit) = vc_limit {
                options = options.with_value_counts(BTreeMap::from([("email".to_string(), limit)]));
            }
            if let Some(ps) = packs {
                options = options.with_metric_packs(Some(ps.clone()));
            }

            let build_profiler = || {
                let mut p = Profiler::new().unique_keys(vec![
                    vec!["region".to_string(), "email".to_string()],
                    vec!["region".to_string(), "tag".to_string()],
                ]);
                if let Some(limit) = vc_limit {
                    p = p.value_counts(BTreeMap::from([("email".to_string(), limit)]));
                }
                if let Some(ps) = packs {
                    p = p.metric_packs(ps.clone());
                }
                p
            };

            // Cross-partition repeat: split right between the two copies of ("RARE", "plain").
            let merged_cross = {
                let headers = vec!["region".to_string(), "email".to_string(), "tag".to_string()];
                let mut left = StreamingColumnCollection::from_options(&options);
                let mut right = StreamingColumnCollection::from_options(&options);
                left.init_columns(&headers);
                right.init_columns(&headers);
                for (r, e, t) in &rows[..71] {
                    left.process_ingested_record(
                        &headers,
                        [
                            IngestedCell::present_text(r),
                            IngestedCell::present_text(e),
                            IngestedCell::present_text(t),
                        ],
                    );
                }
                for (r, e, t) in &rows[71..] {
                    right.process_ingested_record(
                        &headers,
                        [
                            IngestedCell::present_text(r),
                            IngestedCell::present_text(e),
                            IngestedCell::present_text(t),
                        ],
                    );
                }
                left.merge(right);
                FinishedEvidence::new(
                    left.finish_with_options(&options).unwrap(),
                    options.include_quality(),
                )
                .report(
                    DataSource::File {
                        path: "merged.csv".to_string(),
                        format: FileFormat::Csv,
                        size_bytes: 0,
                        modified_at: None,
                        parquet_metadata: None,
                        csv_metadata: None,
                    },
                    ExecutionMetadata::new(rows.len(), headers.len(), 1),
                    &options,
                    None,
                )
            };

            let reports = [
                (
                    "csv",
                    build_profiler()
                        .analyze_bytes(csv_text.as_bytes().to_vec(), FileFormat::Csv, "k.csv")
                        .unwrap(),
                ),
                (
                    "arrow",
                    build_profiler()
                        .analyze_batches(
                            batch.schema(),
                            vec![Ok::<_, arrow::error::ArrowError>(batch.clone())],
                            "k",
                        )
                        .unwrap(),
                ),
                ("merged_cross", merged_cross),
            ];

            for (route, report) in reports {
                let ctx = format!("{route} packs={pack_label} vc={vc_limit:?}");
                let keys = report.composite_keys.as_deref().unwrap_or(&[]);
                let sensitive_key = &keys[0];
                if !sensitive_key.sample_repeated_keys.is_empty() {
                    wrong.push(format!("{ctx}: sensitive key kept samples"));
                }
                let withheld_pair = sensitive_key
                    .samples_withheld
                    .as_ref()
                    .map(|w| (w.column.as_str(), w.reason.as_str()));
                if withheld_pair != Some(("email", "Email")) {
                    wrong.push(format!(
                        "{ctx}: samples_withheld={:?}",
                        sensitive_key.samples_withheld
                    ));
                }
                let plain_key = &keys[1];
                if plain_key.samples_withheld.is_some() {
                    wrong.push(format!("{ctx}: non-sensitive key was withheld"));
                }
                if route != "merged_cross" && plain_key.sample_repeated_keys.is_empty() {
                    wrong.push(format!("{ctx}: non-sensitive key lost sample"));
                }
            }
        }
    }

    assert!(
        wrong.is_empty(),
        "failures ({}):\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn group_and_table_confidence_boundaries_and_null_values() {
    let mut wrong = Vec::new();

    // 1. Table below confidence, one group whose values are ALL sensitive.
    let mut all_sens_group_csv = String::from("region,email,cc\n");
    for i in 0..100 {
        all_sens_group_csv.push_str(&format!("PLAIN,note_{},{}\n", i % 5, i + 1));
    }
    for i in 0..70u64 {
        all_sens_group_csv.push_str(&format!("SECRET,s{i}@corp.com,{}\n", valid_card(i)));
    }
    // Note: 70 / 170 = 41.2% -> for Credit Card (specificity 60): 0.6 * (41.2/50) = 0.494 < 0.5!
    // Add 80 more PLAIN rows so Email (specificity 80) is also well below 0.5: 70/250 = 28% -> 0.448 < 0.5.
    for i in 0..80 {
        all_sens_group_csv.push_str(&format!("PLAIN,note_{},{}\n", i % 5, i + 1));
    }
    for packs in [None, Some(vec![MetricPack::Schema, MetricPack::Statistics])] {
        let mut p = Profiler::new()
            .group_by("region")
            .value_counts(BTreeMap::from([
                ("email".to_string(), 64),
                ("cc".to_string(), 64),
            ]))
            .value_bounds(BTreeMap::from([("cc".to_string(), (Some(500.0), None))]));
        if let Some(ps) = packs.clone() {
            p = p.metric_packs(ps);
        }
        let report = p
            .analyze_bytes(
                all_sens_group_csv.as_bytes().to_vec(),
                FileFormat::Csv,
                "boundary.csv",
            )
            .unwrap();
        // Whole table is below confidence -> cc value_bounds is published on table & PLAIN,
        // but withheld inside SECRET whose values are 100% credit cards (even with vc exceeded!).
        if col(&report, "cc").value_bounds.is_none() {
            wrong.push(format!(
                "all_sens_group packs={packs:?}: table cc value_bounds unexpectedly withheld"
            ));
        }
        if group_col(&report, "PLAIN", "cc").value_bounds.is_none() {
            wrong.push(format!(
                "all_sens_group packs={packs:?}: PLAIN cc value_bounds unexpectedly withheld"
            ));
        }
        if group_col(&report, "SECRET", "cc").value_bounds.is_some() {
            wrong.push(format!(
                "all_sens_group packs={packs:?}: SECRET cc value_bounds leaked"
            ));
        }
        if !matches!(
            group_col(&report, "PLAIN", "email").value_counts,
            Some(ColumnValueCounts::Complete { .. })
        ) {
            wrong.push(format!(
                "all_sens_group packs={packs:?}: PLAIN email not Complete"
            ));
        }
        // SECRET has 70 distinct emails > 64 -> Exceeded (lists no values).
        if group_col(&report, "SECRET", "email").value_counts
            != Some(ColumnValueCounts::exceeded(64))
        {
            wrong.push(format!(
                "all_sens_group packs={packs:?}: SECRET email vc={:?}",
                group_col(&report, "SECRET", "email").value_counts
            ));
        }
    }

    // Also a small all-sensitive group (5 emails <= limit 64) in a non-sensitive table.
    let mut small_secret = String::from("region,email\n");
    for i in 0..100 {
        small_secret.push_str(&format!("PLAIN,note_{}\n", i % 20));
    }
    for i in 0..5 {
        small_secret.push_str(&format!("SECRET,s{i}@corp.com\n"));
    }
    let small_rep = Profiler::new()
        .group_by("region")
        .value_counts(BTreeMap::from([("email".to_string(), 64)]))
        .metric_packs(vec![MetricPack::Schema])
        .analyze_bytes(
            small_secret.as_bytes().to_vec(),
            FileFormat::Csv,
            "small.csv",
        )
        .unwrap();
    if group_col(&small_rep, "SECRET", "email").value_counts
        != Some(ColumnValueCounts::withheld(64, "Email"))
    {
        wrong.push(format!(
            "small_secret: SECRET email vc={:?}",
            group_col(&small_rep, "SECRET", "email").value_counts
        ));
    }
    if !matches!(
        group_col(&small_rep, "PLAIN", "email").value_counts,
        Some(ColumnValueCounts::Complete { .. })
    ) {
        wrong.push("small_secret: PLAIN email not Complete".to_string());
    }

    // 2. Table below confidence everywhere -> values stay published.
    let mut low_conf = String::from("region,email\n");
    for grp in ["A", "B"] {
        low_conf.push_str(&format!("{grp},stray_{grp}@example.com\n"));
        for i in 0..19 {
            low_conf.push_str(&format!("{grp},code_{i}\n"));
        }
    }
    let low_rep = Profiler::new()
        .group_by("region")
        .value_counts(BTreeMap::from([("email".to_string(), 64)]))
        .analyze_bytes(low_conf.as_bytes().to_vec(), FileFormat::Csv, "low.csv")
        .unwrap();
    for grp in ["A", "B"] {
        if !matches!(
            group_col(&low_rep, grp, "email").value_counts,
            Some(ColumnValueCounts::Complete { .. })
        ) {
            wrong.push(format!("low_conf: group {grp} email unexpectedly withheld"));
        }
    }

    // 3. null_values shifts sensitivity across the threshold past the value_counts limit.
    let mut null_csv = String::from("region,email\n");
    for i in 0..70 {
        null_csv.push_str(&format!("BIG,user{i}@corp.com\n"));
    }
    for _ in 0..1000 {
        null_csv.push_str("BIG,missing_token\n");
    }
    for val in ["ceo@example.com", "a", "b", "c"] {
        null_csv.push_str(&format!("RARE,{val}\n"));
    }
    let without_null = Profiler::new()
        .group_by("region")
        .value_counts(BTreeMap::from([("email".to_string(), 64)]))
        .analyze_bytes(null_csv.as_bytes().to_vec(), FileFormat::Csv, "n1.csv")
        .unwrap();
    if !matches!(
        group_col(&without_null, "RARE", "email").value_counts,
        Some(ColumnValueCounts::Complete { .. })
    ) {
        wrong.push("null_values: without null rule RARE should stay Complete".to_string());
    }
    let with_null = Profiler::new()
        .group_by("region")
        .value_counts(BTreeMap::from([("email".to_string(), 64)]))
        .null_values(NullValues::add(["missing_token"]))
        .metric_packs(vec![MetricPack::Schema])
        .analyze_bytes(null_csv.as_bytes().to_vec(), FileFormat::Csv, "n2.csv")
        .unwrap();
    if group_col(&with_null, "RARE", "email").value_counts
        != Some(ColumnValueCounts::withheld(64, "Email"))
    {
        wrong.push(format!(
            "null_values: with null rule RARE email vc={:?}",
            group_col(&with_null, "RARE", "email").value_counts
        ));
    }
    if with_null.to_json().unwrap().contains("ceo@example.com") {
        wrong.push("null_values: ceo@example.com leaked".to_string());
    }

    assert!(
        wrong.is_empty(),
        "failures ({}):\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
