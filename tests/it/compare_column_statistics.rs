//! `compare()` reports each column's statistics (`null_count`, `unique_count`,
//! `min`, `max`, `mean`, `std_dev`), not only the null percentage (#1153).
//!
//! `python/tests/test_compare_column_statistics.py` is the Python twin.

use std::collections::BTreeMap;
use std::io::Write;

use dataprof::{
    ColumnProfile, ColumnStatistic, ColumnStats, CsvParserConfig, DataSource, DataType, EngineType,
    Evidence, EvidenceGap, ExecutionMetadata, MetricPack, NumericStats, ProfileReport, Profiler,
    ReportDelta, ReportSide, SamplingStrategy, StatisticValue, StopCondition, analyze_csv_file,
};
use serde_json::{Value, json};
use tempfile::NamedTempFile;

fn temp_file(suffix: &str, contents: &str) -> NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn profile_csv(contents: &str) -> ProfileReport {
    let file = temp_file(".csv", contents);
    Profiler::new().analyze_file(file.path()).unwrap()
}

fn document(delta: &ReportDelta) -> Value {
    serde_json::to_value(delta).unwrap()
}

/// Every pairing of live report and flat summary forms for two reports.
fn report_forms(a: &ProfileReport, b: &ProfileReport) -> Vec<(&'static str, Value)> {
    let native = |report: &ProfileReport| ReportSide::from_report(report);
    let flat = |report: &ProfileReport| {
        ReportSide::from_summary_json(&report.summary_json().unwrap()).unwrap()
    };
    let delta = |left: ReportSide, right: ReportSide| {
        serde_json::to_value(ReportDelta::between_sides(&left, &right)).unwrap()
    };
    vec![
        ("report/report", delta(native(a), native(b))),
        ("summary/summary", delta(flat(a), flat(b))),
        ("report/summary", delta(native(a), flat(b))),
        ("summary/report", delta(flat(a), native(b))),
    ]
}

fn x100_rows(scale: f64) -> Vec<(&'static str, f64)> {
    let mut rows = Vec::with_capacity(100);
    for _ in 0..50 {
        rows.push(("A", 10.0 * scale));
    }
    for _ in 0..50 {
        rows.push(("B", 100.0 * scale));
    }
    rows
}

fn x100_csv(scale: f64) -> String {
    let mut out = String::from("segment,amount\n");
    for (seg, amt) in x100_rows(scale) {
        out.push_str(&format!("{seg},{amt:.1}\n"));
    }
    out
}

fn x100_jsonl(scale: f64) -> String {
    let mut out = String::new();
    for (seg, amt) in x100_rows(scale) {
        out.push_str(&format!(r#"{{"segment":"{seg}","amount":{amt:.1}}}"#));
        out.push('\n');
    }
    out
}

#[cfg(feature = "parquet")]
fn write_parquet_x100(scale: f64) -> NamedTempFile {
    use std::sync::Arc;

    use arrow::array::{Float64Array, StringArray};
    use arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let rows = x100_rows(scale);
    let schema = Arc::new(Schema::new(vec![
        Field::new("segment", ArrowType::Utf8, false),
        Field::new("amount", ArrowType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(seg, _)| *seg).collect::<Vec<_>>(),
            )),
            Arc::new(Float64Array::from(
                rows.iter().map(|(_, amt)| *amt).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let file = NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    file
}

fn x100_route_pairs() -> Vec<(String, ProfileReport, ProfileReport)> {
    let csv_a_text = x100_csv(1.0);
    let csv_b_text = x100_csv(100.0);
    let csv_a = temp_file(".csv", &csv_a_text);
    let csv_b = temp_file(".csv", &csv_b_text);

    let mut pairs = vec![(
        "csv standard".to_string(),
        analyze_csv_file(csv_a.path(), &CsvParserConfig::default()).unwrap(),
        analyze_csv_file(csv_b.path(), &CsvParserConfig::default()).unwrap(),
    )];

    #[cfg(feature = "async-streaming")]
    {
        use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
        let rt = tokio::runtime::Runtime::new().unwrap();
        let bytes_report = |text: &str| {
            let source = BytesSource::new(
                text.as_bytes().to_vec().into(),
                AsyncSourceInfo::new("inline.csv", FileFormat::Csv),
            );
            rt.block_on(Profiler::new().profile_stream(source)).unwrap()
        };
        pairs.push((
            "csv bytes".to_string(),
            bytes_report(&csv_a_text),
            bytes_report(&csv_b_text),
        ));
    }

    for engine in [
        EngineType::Auto,
        EngineType::Incremental,
        EngineType::Columnar,
    ] {
        pairs.push((
            format!("csv {engine:?}"),
            Profiler::new()
                .engine(engine)
                .analyze_file(csv_a.path())
                .unwrap(),
            Profiler::new()
                .engine(engine)
                .analyze_file(csv_b.path())
                .unwrap(),
        ));
    }

    let jsonl_a = temp_file(".jsonl", &x100_jsonl(1.0));
    let jsonl_b = temp_file(".jsonl", &x100_jsonl(100.0));
    pairs.push((
        "jsonl".to_string(),
        Profiler::new().analyze_file(jsonl_a.path()).unwrap(),
        Profiler::new().analyze_file(jsonl_b.path()).unwrap(),
    ));

    #[cfg(feature = "parquet")]
    {
        let pq_a = write_parquet_x100(1.0);
        let pq_b = write_parquet_x100(100.0);
        pairs.push((
            "parquet".to_string(),
            Profiler::new().analyze_file(pq_a.path()).unwrap(),
            Profiler::new().analyze_file(pq_b.path()).unwrap(),
        ));
    }

    pairs
}

#[test]
fn unit_change_x100_identical_across_all_routes_and_summary_forms() {
    let pairs = x100_route_pairs();
    let baseline_delta = document(&ReportDelta::between(&pairs[0].1, &pairs[0].2));
    let expected_segment = baseline_delta["columns"]["segment"]["statistics"].clone();
    let expected_amount = baseline_delta["columns"]["amount"]["statistics"].clone();

    // Verify exact order and values on the reference delta first.
    let seg_keys: Vec<&String> = expected_segment.as_object().unwrap().keys().collect();
    assert_eq!(seg_keys, ["null_count", "unique_count"]);
    let amt_keys: Vec<&String> = expected_amount.as_object().unwrap().keys().collect();
    assert_eq!(
        amt_keys,
        [
            "null_count",
            "unique_count",
            "min",
            "max",
            "mean",
            "std_dev"
        ]
    );
    assert_eq!(expected_amount["min"]["a"], json!(10.0));
    assert_eq!(expected_amount["min"]["b"], json!(1000.0));
    assert_eq!(expected_amount["min"]["delta"], json!(990.0));
    assert_eq!(expected_amount["min"]["rel_pct"], json!(9900.0));
    assert_eq!(expected_amount["max"]["a"], json!(100.0));
    assert_eq!(expected_amount["max"]["b"], json!(10000.0));
    assert_eq!(expected_amount["max"]["delta"], json!(9900.0));
    assert_eq!(expected_amount["max"]["rel_pct"], json!(9900.0));
    assert_eq!(expected_amount["mean"]["a"], json!(55.0));
    assert_eq!(expected_amount["mean"]["b"], json!(5500.0));
    assert_eq!(expected_amount["mean"]["delta"], json!(5445.0));
    assert_eq!(expected_amount["mean"]["rel_pct"], json!(9900.0));
    assert_eq!(expected_amount["std_dev"]["rel_pct"], json!(9900.0));
    assert_eq!(expected_amount["null_count"]["a"], json!(0));
    assert_eq!(expected_amount["null_count"]["b"], json!(0));
    assert_eq!(expected_amount["null_count"]["delta"], json!(0));
    assert_eq!(expected_amount["null_count"]["rel_pct"], Value::Null);
    assert_eq!(expected_amount["unique_count"]["a"], json!(2));
    assert_eq!(expected_amount["unique_count"]["b"], json!(2));
    assert_eq!(expected_amount["unique_count"]["delta"], json!(0));
    assert_eq!(expected_amount["unique_count"]["rel_pct"], json!(0.0));
    assert_eq!(
        expected_amount["unique_count"]["approximate"],
        json!({"a": false, "b": false})
    );

    // Collect every wrong (route, form, column, statistic) before asserting.
    let mut wrong = Vec::new();
    for (route, a, b) in &pairs {
        for (form, delta) in report_forms(a, b) {
            for (column, expected) in [("segment", &expected_segment), ("amount", &expected_amount)]
            {
                let got = &delta["columns"][column]["statistics"];
                let expected_obj = expected.as_object().unwrap();
                let Some(got_obj) = got.as_object() else {
                    wrong.push(format!(
                        "{route}/{form}/{column}: missing statistics object"
                    ));
                    continue;
                };
                let got_keys: Vec<&String> = got_obj.keys().collect();
                let exp_keys: Vec<&String> = expected_obj.keys().collect();
                if got_keys != exp_keys {
                    wrong.push(format!(
                        "{route}/{form}/{column}: key order {got_keys:?} != {exp_keys:?}"
                    ));
                }
                for (stat, exp_val) in expected_obj {
                    let got_val = got_obj.get(stat);
                    if got_val != Some(exp_val) {
                        wrong.push(format!(
                            "{route}/{form}/{column}/{stat}: got {got_val:?}, expected {exp_val}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "mismatches:\n{}", wrong.join("\n"));
}

#[test]
fn column_absent_on_one_side_leaves_missing_side_and_deltas_null() {
    let a = profile_csv("only_a,shared\n10,1\n20,2\n");
    let b = profile_csv("shared,only_b\n1,5\n2,15\n");
    for (form, delta) in report_forms(&a, &b) {
        let only_a = &delta["columns"]["only_a"]["statistics"];
        assert_eq!(only_a["min"]["a"], json!(10.0), "{form}");
        assert!(only_a["min"]["b"].is_null(), "{form}");
        assert!(only_a["min"]["delta"].is_null(), "{form}");
        assert!(only_a["min"]["rel_pct"].is_null(), "{form}");
        assert_eq!(only_a["unique_count"]["a"], json!(2), "{form}");
        assert!(only_a["unique_count"]["b"].is_null(), "{form}");
        assert_eq!(
            only_a["unique_count"]["approximate"],
            json!({"a": false, "b": null}),
            "{form}"
        );

        let only_b = &delta["columns"]["only_b"]["statistics"];
        assert!(only_b["min"]["a"].is_null(), "{form}");
        assert_eq!(only_b["min"]["b"], json!(5.0), "{form}");
        assert!(only_b["min"]["delta"].is_null(), "{form}");
        assert!(only_b["min"]["rel_pct"].is_null(), "{form}");
        assert_eq!(
            only_b["unique_count"]["approximate"],
            json!({"a": null, "b": false}),
            "{form}"
        );
    }
}

#[test]
fn all_null_and_empty_numeric_stats_read_as_none_never_zero() {
    let all_null = profile_csv("id,x\n1,\n2,\n3,\n");
    let populated = profile_csv("id,x\n1,10\n2,20\n3,30\n");
    for (form, delta) in report_forms(&all_null, &populated) {
        let stats = &delta["columns"]["x"]["statistics"];
        assert_eq!(stats["null_count"]["a"], json!(3), "{form}");
        assert_eq!(stats["null_count"]["b"], json!(0), "{form}");
        assert_eq!(stats["null_count"]["delta"], json!(-3), "{form}");
        for name in ["min", "max", "mean", "std_dev"] {
            assert!(
                stats[name]["a"].is_null(),
                "{form}/{name}: all-null side must be None, got {}",
                stats[name]["a"]
            );
            assert!(stats[name]["b"].is_number(), "{form}/{name}");
            assert!(stats[name]["delta"].is_null(), "{form}/{name}");
            assert!(stats[name]["rel_pct"].is_null(), "{form}/{name}");
        }
    }

    // Synthetic report carrying NumericStats::empty() (which has min: 0.0) on
    // a column with no non-null values must still read as None, never 0.0.
    let synthetic = ProfileReport::new(
        DataSource::DataFrame {
            name: "empty".into(),
            source_library: dataprof::DataFrameLibrary::Custom("test".into()),
            row_count: 3,
            column_count: 1,
            memory_bytes: None,
            columns_declared: Some(true),
        },
        vec![ColumnProfile {
            name: "x".into(),
            data_type: DataType::Float,
            null_count: 3,
            total_count: 3,
            unique_count: Some(0),
            unique_count_is_approximate: Some(false),
            unique_count_lower_bound: None,
            fingerprint: None,
            invalid_count: None,
            type_homogeneity: None,
            locale_number_count: None,
            zero_padded_count: None,
            pattern_values_checked: None,
            native_type: None,
            stats: ColumnStats::Numeric(NumericStats::empty()),
            patterns: None,
        }],
        ExecutionMetadata::new(3, 1, 0),
        None,
    );
    let delta = ReportDelta::between(&synthetic, &synthetic);
    let col = &delta.columns[0];
    for stat in [
        ColumnStatistic::Min,
        ColumnStatistic::Max,
        ColumnStatistic::Mean,
        ColumnStatistic::StdDev,
    ] {
        assert!(
            !col.statistics.contains_key(&stat),
            "NumericStats::empty() on an all-null column must not invent {stat:?}"
        );
    }
    assert_eq!(
        col.statistics[&ColumnStatistic::NullCount].a,
        Some(StatisticValue::Count(3))
    );

    // Flat summary with NumericStats::empty() zeros on an all-null column.
    let summary_json = json!({
        "source": "empty",
        "execution": {
            "rows_processed": 3,
            "source_exhausted": true,
            "sampling_applied": false,
            "error_count": 0
        },
        "columns": [{
            "name": "x",
            "data_type": "float",
            "total_count": 3,
            "null_count": 3,
            "null_percentage": 100.0,
            "unique_count": 0,
            "unique_count_is_approximate": false,
            "stats": { "min": 0.0, "max": 0.0, "mean": 0.0, "std_dev": 0.0 }
        }],
        "quality": null
    })
    .to_string();
    let side = ReportSide::from_summary_json(&summary_json).unwrap();
    let summary_delta = ReportDelta::between_sides(&side, &side);
    for stat in [
        ColumnStatistic::Min,
        ColumnStatistic::Max,
        ColumnStatistic::Mean,
        ColumnStatistic::StdDev,
    ] {
        assert!(
            !summary_delta.columns[0].statistics.contains_key(&stat),
            "summary empty-column zeros must not invent {stat:?}"
        );
    }
}

#[test]
fn numeric_to_text_type_change_has_a_and_none_for_b() {
    let a = profile_csv("v\n10\n20\n30\n");
    let b = profile_csv("v\nalpha\nbeta\ngamma\n");
    for (form, delta) in report_forms(&a, &b) {
        let stats = &delta["columns"]["v"]["statistics"];
        assert_eq!(stats["null_count"]["delta"], json!(0), "{form}");
        assert_eq!(stats["unique_count"]["delta"], json!(0), "{form}");
        for name in ["min", "max", "mean", "std_dev"] {
            assert!(stats[name]["a"].is_number(), "{form}/{name}");
            assert!(stats[name]["b"].is_null(), "{form}/{name}");
            assert!(stats[name]["delta"].is_null(), "{form}/{name}");
            assert!(stats[name]["rel_pct"].is_null(), "{form}/{name}");
        }
        assert_eq!(
            stats["min"]["exact"],
            json!({"a": "10", "b": null}),
            "{form}"
        );
    }
}

#[test]
fn negative_and_zero_baseline_rel_pct_and_signs() {
    let a = profile_csv("neg,zero\n-10.0,0.0\n-10.0,0.0\n");
    let b = profile_csv("neg,zero\n-5.0,25.0\n-5.0,25.0\n");
    for (form, delta) in report_forms(&a, &b) {
        let neg = &delta["columns"]["neg"]["statistics"];
        assert_eq!(neg["min"]["a"], json!(-10.0), "{form}");
        assert_eq!(neg["min"]["b"], json!(-5.0), "{form}");
        assert_eq!(neg["min"]["delta"], json!(5.0), "{form}");
        assert_eq!(neg["min"]["rel_pct"], json!(50.0), "{form}");
        assert_eq!(neg["mean"]["delta"], json!(5.0), "{form}");
        assert_eq!(neg["mean"]["rel_pct"], json!(50.0), "{form}");

        let zero = &delta["columns"]["zero"]["statistics"];
        assert_eq!(zero["min"]["a"], json!(0.0), "{form}");
        assert_eq!(zero["min"]["b"], json!(25.0), "{form}");
        assert_eq!(zero["min"]["delta"], json!(25.0), "{form}");
        assert!(zero["min"]["rel_pct"].is_null(), "{form}");
        assert!(zero["std_dev"]["rel_pct"].is_null(), "{form}");
    }
}

#[test]
fn integers_past_2_to_53_compute_exact_delta_1() {
    // 2^53 = 9007199254740992 and 2^53 + 1 = 9007199254740993 round to the
    // same f64 (9007199254740992.0), so f64 subtraction would yield 0.0.
    let a = profile_csv("ts\n9007199254740992\n9007199254740992\n");
    let b = profile_csv("ts\n9007199254740993\n9007199254740993\n");
    for (form, delta) in report_forms(&a, &b) {
        for stat in ["min", "max"] {
            let entry = &delta["columns"]["ts"]["statistics"][stat];
            assert_eq!(entry["delta"], json!(1.0), "{form}/{stat}");
            assert_eq!(
                entry["exact"],
                json!({"a": "9007199254740992", "b": "9007199254740993"}),
                "{form}/{stat}"
            );
        }
    }
}

#[cfg(feature = "parquet")]
#[test]
fn decimal_typed_columns_carry_exact_strings_and_exact_delta() {
    use std::sync::Arc;

    use arrow::array::Decimal128Array;
    use arrow::datatypes::{DataType as ArrowType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let write_decimal = |unscaled: i128| {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "price",
            ArrowType::Decimal128(22, 4),
            false,
        )]));
        let array = Decimal128Array::from(vec![unscaled, unscaled])
            .with_precision_and_scale(22, 4)
            .unwrap();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap();
        let file = NamedTempFile::with_suffix(".parquet").unwrap();
        let mut writer = ArrowWriter::try_new(file.reopen().unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        file
    };

    // 10000000000000000.0001 vs 10000000000000000.0002: past 2^53, identical
    // in f64, differing by 0.0001 in exact decimal.
    let file_a = write_decimal(100_000_000_000_000_000_001);
    let file_b = write_decimal(100_000_000_000_000_000_002);
    let a = Profiler::new().analyze_file(file_a.path()).unwrap();
    let b = Profiler::new().analyze_file(file_b.path()).unwrap();
    for (form, delta) in report_forms(&a, &b) {
        for stat in ["min", "max"] {
            let entry = &delta["columns"]["price"]["statistics"][stat];
            assert_eq!(entry["delta"], json!(0.0001), "{form}/{stat}");
            assert_eq!(
                entry["exact"],
                json!({"a": "10000000000000000.0001", "b": "10000000000000000.0002"}),
                "{form}/{stat}"
            );
        }
    }
}

#[test]
fn float_column_omits_exact_key() {
    let a = profile_csv("x\n1.25\n2.75\n");
    let b = profile_csv("x\n2.5\n5.5\n");
    for (form, delta) in report_forms(&a, &b) {
        for stat in ["min", "max"] {
            let obj = delta["columns"]["x"]["statistics"][stat]
                .as_object()
                .unwrap();
            assert!(
                !obj.contains_key("exact"),
                "{form}/{stat} on float column must omit `exact`"
            );
        }
    }
}

#[test]
fn unique_count_exact_vs_approximate_matches_gate_fields() {
    let rows: String = (0..100).map(|i| format!("{i}\n")).collect();
    let file = temp_file(".csv", &format!("k\n{rows}"));
    let exact = Profiler::new()
        .unique_count_exact_limits(BTreeMap::from([("k".to_string(), 200)]))
        .analyze_file(file.path())
        .unwrap();
    let approx = Profiler::new()
        .unique_count_exact_limits(BTreeMap::from([("k".to_string(), 10)]))
        .analyze_file(file.path())
        .unwrap();
    assert_eq!(
        exact.column_profiles[0].unique_count_is_approximate,
        Some(false)
    );
    assert_eq!(
        approx.column_profiles[0].unique_count_is_approximate,
        Some(true)
    );

    for (form, delta) in report_forms(&exact, &approx) {
        let entry = &delta["columns"]["k"]["statistics"]["unique_count"];
        assert_eq!(entry["a"], json!(100), "{form}");
        assert!(entry["b"].as_u64().is_some(), "{form}");
        assert!(entry["delta"].as_i64().is_some(), "{form}");
        assert_eq!(
            entry["approximate"],
            json!({"a": false, "b": true}),
            "{form}"
        );
    }

    // A legacy summary without `unique_count_is_approximate` reads as null.
    let mut legacy: Value = serde_json::from_str(&exact.summary_json().unwrap()).unwrap();
    legacy["columns"][0]
        .as_object_mut()
        .unwrap()
        .remove("unique_count_is_approximate");
    let legacy_side = ReportSide::from_summary_json(&legacy.to_string()).unwrap();
    let delta = document(&ReportDelta::between_sides(
        &legacy_side,
        &ReportSide::from_report(&exact),
    ));
    assert_eq!(
        delta["columns"]["k"]["statistics"]["unique_count"]["approximate"],
        json!({"a": null, "b": false})
    );
}

#[test]
fn one_new_null_in_30000_rows_shows_null_count_delta_1() {
    let mut rows_a = String::from("id,v\n");
    let mut rows_b = String::from("id,v\n");
    for i in 0..30_000 {
        rows_a.push_str(&format!("{i},{i}\n"));
        if i == 0 {
            rows_b.push_str(&format!("{i},\n"));
        } else {
            rows_b.push_str(&format!("{i},{i}\n"));
        }
    }
    let a = profile_csv(&rows_a);
    let b = profile_csv(&rows_b);
    for (form, delta) in report_forms(&a, &b) {
        let col = &delta["columns"]["v"];
        assert_eq!(col["null_pct_delta"], json!(0.0), "{form}");
        let nc = &col["statistics"]["null_count"];
        assert_eq!(nc["a"], json!(0), "{form}");
        assert_eq!(nc["b"], json!(1), "{form}");
        assert_eq!(nc["delta"], json!(1), "{form}");
        assert!(nc["rel_pct"].is_null(), "{form}");
    }
}

#[test]
fn evidence_reflects_scan_coverage_and_does_not_mark_over_10k_aggregates_sampled() {
    // 1. Truncated and sampled scans mark every statistic with the scan gap.
    let rows: String = (0..200).map(|i| format!("{i}\n")).collect();
    let file = temp_file(".csv", &format!("v\n{rows}"));
    let exact = Profiler::new().analyze_file(file.path()).unwrap();
    let truncated = Profiler::new()
        .stop_when(StopCondition::MaxRows(50))
        .analyze_file(file.path())
        .unwrap();
    let sampled = Profiler::new()
        .sampling(SamplingStrategy::Reservoir { size: 50 })
        .analyze_file(file.path())
        .unwrap();

    for (label, partial, expected_gap) in [
        ("truncated", &truncated, EvidenceGap::Truncated),
        ("sampled", &sampled, EvidenceGap::Sampled),
    ] {
        let delta = ReportDelta::between(&exact, partial);
        let col = &delta.columns[0];
        assert_eq!(col.statistics.len(), 6, "{label}");
        for (stat, change) in &col.statistics {
            assert_eq!(change.evidence.a, Evidence::Complete, "{label}/{stat:?}");
            assert_eq!(
                change.evidence.b.gap(),
                Some(expected_gap),
                "{label}/{stat:?}"
            );
        }
    }

    // 2. Full scan above the 10,000-row reservoir threshold: NumericStats
    // sets `is_approximate: Some(true)` for order/shape stats, yet min/max/
    // mean/std_dev still cover every scanned value and keep Complete evidence.
    let mut big = String::from("v\n");
    for i in 0..10_500 {
        big.push_str(&format!("{i}\n"));
    }
    let big_report = profile_csv(&big);
    let ColumnStats::Numeric(stats) = &big_report.column_profiles[0].stats else {
        panic!("expected numeric stats");
    };
    assert_eq!(stats.is_approximate, Some(true));
    let delta = ReportDelta::between(&big_report, &big_report);
    for (stat, change) in &delta.columns[0].statistics {
        assert_eq!(
            change.evidence.a,
            Evidence::Complete,
            "full scan >10k {stat:?} must not be marked quality_sampled"
        );
        assert_eq!(change.evidence.b, Evidence::Complete, "{stat:?}");
    }
}

#[test]
fn live_vs_reloaded_json_matches_near_4e11() {
    // Near 4e11, rounded_4 is not idempotent: 400000000000.0003662109375
    // serializes to a value that plain rounded_4 would move again on reload.
    let live = profile_csv("x\n1.5\n400000000000.0003662109375\n");
    let reloaded: ProfileReport = serde_json::from_str(&live.to_json().unwrap()).unwrap();
    let summary = ReportSide::from_summary_json(&live.summary_json().unwrap()).unwrap();

    for (label, delta) in [
        (
            "live/reloaded",
            document(&ReportDelta::between(&live, &reloaded)),
        ),
        (
            "live/summary",
            document(&ReportDelta::between_sides(
                &ReportSide::from_report(&live),
                &summary,
            )),
        ),
    ] {
        let max = &delta["columns"]["x"]["statistics"]["max"];
        assert_eq!(max["a"], max["b"], "{label}");
        assert_eq!(max["delta"], json!(0.0), "{label}");
        assert_eq!(max["rel_pct"], json!(0.0), "{label}");
    }
}

#[test]
fn configuration_duplicate_rows_exact_limit_across_reports_and_summaries() {
    let file = temp_file(".csv", "a,b\n1,2\n3,4\n");
    let default_a = Profiler::new().analyze_file(file.path()).unwrap();
    let default_b = Profiler::new().analyze_file(file.path()).unwrap();
    let custom = Profiler::new()
        .duplicate_rows_exact_limit(250)
        .analyze_file(file.path())
        .unwrap();
    let no_quality = Profiler::new()
        .metric_packs(vec![MetricPack::Schema, MetricPack::Statistics])
        .analyze_file(file.path())
        .unwrap();

    for (form, delta) in report_forms(&default_a, &default_b) {
        let cfg = &delta["configuration"]["duplicate_rows_exact_limit"];
        assert_eq!(cfg["a"], json!(1_000_000), "{form}");
        assert_eq!(cfg["b"], json!(1_000_000), "{form}");
        assert_eq!(cfg["same"], json!(true), "{form}");
    }

    for (form, delta) in report_forms(&default_a, &custom) {
        let cfg = &delta["configuration"]["duplicate_rows_exact_limit"];
        assert_eq!(cfg["a"], json!(1_000_000), "{form}");
        assert_eq!(cfg["b"], json!(250), "{form}");
        assert_eq!(cfg["same"], json!(false), "{form}");
    }

    for (form, delta) in report_forms(&default_a, &no_quality) {
        let cfg = &delta["configuration"]["duplicate_rows_exact_limit"];
        assert_eq!(cfg["a"], json!(1_000_000), "{form}");
        assert!(cfg["b"].is_null(), "{form}");
        assert!(cfg["same"].is_null(), "{form}");
    }

    // Legacy summary without `duplicate_rows_exact_limit`.
    let mut legacy: Value = serde_json::from_str(&default_a.summary_json().unwrap()).unwrap();
    legacy["quality"]["uniqueness"]
        .as_object_mut()
        .unwrap()
        .remove("duplicate_rows_exact_limit");
    let legacy_side = ReportSide::from_summary_json(&legacy.to_string()).unwrap();
    let delta = document(&ReportDelta::between_sides(
        &legacy_side,
        &ReportSide::from_report(&custom),
    ));
    let cfg = &delta["configuration"]["duplicate_rows_exact_limit"];
    assert!(cfg["a"].is_null());
    assert_eq!(cfg["b"], json!(250));
    assert!(cfg["same"].is_null());
}
