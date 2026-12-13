//! One effective null decision from ingestion through serialized metrics (#846).
use dataprof::{
    AnalysisOptions, ColumnProfile, CsvParserConfig, EngineType, MetricPack, NullValues,
    ProfileReport, Profiler, ReportDelta, ReportSide, analyze_csv_file_with_options,
    analyze_csv_from_reader_with_options, analyze_json_from_reader_with_options,
};
use serde_json::{Value, json};
use std::io::Cursor;
use tempfile::NamedTempFile;

fn file(suffix: &str, data: impl AsRef<[u8]>) -> NamedTempFile {
    let file = NamedTempFile::with_suffix(suffix).unwrap();
    std::fs::write(file.path(), data).unwrap();
    file
}
fn options(values: NullValues) -> AnalysisOptions {
    AnalysisOptions::default().with_null_values(values)
}
fn csv(text: &str, values: NullValues) -> ProfileReport {
    let f = file(".csv", text);
    analyze_csv_file_with_options(f.path(), &CsvParserConfig::default(), &options(values)).unwrap()
}
fn column(profile: &ColumnProfile) -> Value {
    let mut doc = serde_json::to_value(profile).unwrap();
    doc.as_object_mut().unwrap().remove("native_type");
    doc
}
fn metrics(report: &ProfileReport) -> Value {
    serde_json::to_value(&report.quality.as_ref().unwrap().metrics).unwrap()
}

const CSV: &str = "v\nNA\n ND \n-\n?\nn.d.\nnd\n\"\"\n\"  \"\nok\n";
const JSON: &str = r#"[{"v":"NA"},{"v":" ND "},{"v":"-"},{"v":"?"},{"v":"n.d."},{"v":"nd"},{"v":""},{"v":"  "},{"v":"ok"}]"#;
fn jsonl() -> String {
    serde_json::from_str::<Vec<Value>>(JSON)
        .unwrap()
        .into_iter()
        .map(|v| format!("{v}\n"))
        .collect()
}
fn cases() -> [(NullValues, usize); 5] {
    [
        (NullValues::default(), 3),
        (NullValues::add(["-", "?", "n.d.", "ND", " ND "]), 7),
        (NullValues::replace(["", "ND"]), 3),
        (NullValues::replace([]), 0),
        (
            NullValues::from_columns([
                ("*", NullValues::add(["ND"])),
                ("v", NullValues::replace(["", "nd", "?"])),
            ]),
            4,
        ),
    ]
}
#[test]
fn text_routes_share_one_population() {
    let csv_file = file(".csv", CSV);
    let json_file = file(".json", JSON);
    let lines = jsonl();
    let jsonl_file = file(".jsonl", &lines);
    for (values, count) in cases() {
        let opt = options(values.clone());
        let oracle = csv(CSV, values.clone());
        let expected = column(&oracle.column_profiles[0]);
        assert_eq!(expected["null_count"], count);
        assert_eq!(expected["pattern_values_checked"], 9 - count);
        assert_eq!(metrics(&oracle)["consistency"]["values_checked"], 9 - count);
        let (cols, _, _, _) =
            analyze_csv_from_reader_with_options(CSV.as_bytes(), &Default::default(), &opt)
                .unwrap();
        assert_eq!(column(&cols[0]), expected);
        for input in [JSON, &lines] {
            let (cols, ..) = analyze_json_from_reader_with_options(
                Cursor::new(input),
                &Default::default(),
                &opt,
            )
            .unwrap();
            assert_eq!(column(&cols[0]), expected);
        }
        let profiler = Profiler::new().null_values(values.clone());
        for path in [json_file.path(), jsonl_file.path()] {
            let report = profiler.analyze_file(path).unwrap();
            assert_eq!(column(&report.column_profiles[0]), expected);
            assert_eq!(metrics(&report), metrics(&oracle));
        }
        for engine in [
            EngineType::Auto,
            EngineType::Incremental,
            EngineType::Columnar,
        ] {
            if engine == EngineType::Columnar && !cfg!(feature = "arrow") {
                continue;
            }
            let result = Profiler::new()
                .engine(engine)
                .null_values(values.clone())
                .analyze_file(csv_file.path());
            if engine == EngineType::Columnar && values.keeps_blanks() {
                assert!(result.unwrap_err().to_string().contains("empty"));
                continue;
            }
            let report = result.unwrap();
            assert_eq!(column(&report.column_profiles[0]), expected, "{engine:?}");
            assert_eq!(metrics(&report), metrics(&oracle));
        }
    }
    assert_eq!(
        Profiler::new()
            .analyze_file(csv_file.path())
            .unwrap()
            .column_profiles[0]
            .null_count,
        3
    );
}

#[test]
fn vocabulary_survives_writers_projection_and_skipped_quality() {
    let values = NullValues::from_columns([
        ("*", NullValues::add([" ND ", "ND"])),
        ("a", NullValues::add(["-200", "-2e2"])),
        ("b", NullValues::add(["ND"])),
    ]);
    let text = "a,b\n-200,-200\n1,1\n";
    let report = csv(text, values.clone());
    assert_eq!(report.column_profiles[0].null_count, 1);
    assert_eq!(report.column_profiles[1].null_count, 0);
    let expected = serde_json::to_value(values.to_null_token_set()).unwrap();
    assert_eq!(expected["columns"]["a"]["numbers"], json!(["-2e2"]));
    assert_eq!(expected["columns"].as_object().unwrap().len(), 1);
    let restored: ProfileReport = serde_json::from_str(&report.to_json().unwrap()).unwrap();
    let summary = ReportSide::from_summary_json(&report.summary_json().unwrap()).unwrap();
    let baseline = csv(text, NullValues::add([" NA ", "NaN", " NuLl "]));
    assert_eq!(
        serde_json::to_value(&baseline).unwrap()["metric_semantics"]["null_tokens"],
        "common_markers"
    );
    for side in [ReportSide::from_report(&restored), summary] {
        assert_eq!(
            ReportDelta::between_sides(&side, &ReportSide::from_report(&baseline))
                .metric_semantics
                .comparable,
            Some(false)
        );
    }
    for source in [text, "a,b\n"] {
        let f = file(".csv", source);
        let r = Profiler::new()
            .null_values(values.clone())
            .columns(vec!["b".into()])
            .metric_packs(vec![MetricPack::Schema])
            .analyze_file(f.path())
            .unwrap();
        assert!(r.quality.is_none());
        assert_eq!(
            serde_json::to_value(r).unwrap()["metric_semantics"]["null_tokens"],
            expected
        );
    }
    let invalid =
        NullValues::from_columns([("a", NullValues::default()), ("a", NullValues::default())]);
    assert!(
        Profiler::new()
            .null_values(invalid)
            .analyze_file("does-not-exist.csv")
            .unwrap_err()
            .to_string()
            .contains("null_values")
    );
    let unknown = NullValues::default().with_column("unknown", NullValues::default());
    assert!(
        analyze_csv_from_reader_with_options(
            text.as_bytes(),
            &Default::default(),
            &options(unknown)
        )
        .err()
        .unwrap()
        .to_string()
        .contains("unknown")
    );
}

#[test]
fn profiler_config_resolves_per_column_markers() {
    let values = NullValues::from_columns([
        ("*", NullValues::add(["ND"])),
        ("a", NullValues::replace(["-200", ""])),
    ]);
    let text = "a,b\n-200,-200\nNA,NA\nND,ND\n1,1\n";
    let expected = csv(text, values.clone());
    let json = r#"[{"a":-200.0,"b":-200},{"a":"NA","b":"NA"},{"a":"ND","b":"ND"},{"a":1,"b":1}]"#;
    let input = file(".csv", text);
    let mut config = dataprof::ProfilerConfig::default();
    config.null_values = values.clone();
    let profiler = Profiler::with_config(config);
    let report = profiler.analyze_file(input.path()).unwrap();
    assert_eq!(report.column_profiles[0].null_count, 1);
    assert_eq!(report.column_profiles[1].null_count, 2);
    let json_file = file(".json", json);
    let json_report = profiler.analyze_file(json_file.path()).unwrap();
    for r in [&report, &json_report] {
        assert_eq!(
            column(&r.column_profiles[0]),
            column(&expected.column_profiles[0])
        );
        assert_eq!(
            column(&r.column_profiles[1]),
            column(&expected.column_profiles[1])
        );
        assert_eq!(metrics(r), metrics(&expected));
    }
}

fn numbers(tail: &str) -> String {
    let mut text = String::from("v\n");
    for n in 1..=20 {
        text.push_str(&format!("{n}\n"));
    }
    text + tail
}
fn assert_numeric(report: &ProfileReport, missing: bool) {
    let c = column(&report.column_profiles[0]);
    let n = &c["stats"]["Numeric"];
    let m = metrics(report);
    let a = &m["accuracy"];
    assert_eq!(c["total_count"], 22);
    assert_eq!(c["invalid_count"], 0);
    if !missing {
        assert_eq!(c["null_count"], 0);
        assert_eq!(n["mean"], -8.6364);
        assert_eq!(n["outlier_count"], 2);
        assert_eq!(a["outlier_values_checked"], 22);
        return;
    }
    assert_eq!(c["null_count"], 2);
    assert_eq!(c["unique_count"], 20);
    assert_eq!(c["pattern_values_checked"], 20);
    assert_eq!(m["completeness"]["missing_values_ratio"], 9.09);
    assert_eq!(m["completeness"]["complete_records_ratio"], 90.91);
    assert_eq!(n["min"], 1.0);
    assert_eq!(n["max"], 20.0);
    assert_eq!(n["mean"], 10.5);
    assert_eq!(n["median"], 10.5);
    assert_eq!(n["quartiles"]["q1"], 5.75);
    assert_eq!(n["quartiles"]["q3"], 15.25);
    assert_eq!(n["outlier_count"], 0);
    assert_eq!(a["outlier_values_checked"], 20);
    assert_eq!(a["outlier_ratio"], 0.0);
    assert_eq!(a["contributions"][0]["coverage"], "complete");
}

#[test]
fn numeric_spellings_leave_every_aggregate_and_the_sample() {
    let text = numbers("-200\n-200.0\n");
    assert_numeric(&csv(&text, Default::default()), false);
    let control = csv(&numbers("ND\n?\n"), NullValues::add(["ND", "?"]));
    assert_numeric(&control, true);
    for tail in ["-200\n-200.0\n", "-2e2\n+99999.0\n"] {
        let r = csv(&numbers(tail), NullValues::add(["-200", "99999"]));
        assert_numeric(&r, true);
        assert_eq!(
            column(&r.column_profiles[0]),
            column(&control.column_profiles[0])
        );
        assert_eq!(metrics(&r), metrics(&control));
    }
    let r = csv("v\n-0\n+0.0\n0e3\n", NullValues::add(["0"]));
    assert_eq!(r.column_profiles[0].null_count, 3);
    assert!(matches!(
        r.column_profiles[0].stats,
        dataprof::ColumnStats::None
    ));
    let r = csv(
        "v\n9007199254740993\n9007199254740992\n",
        NullValues::add(["9007199254740993"]),
    );
    assert_eq!(
        column(&r.column_profiles[0])["stats"]["Numeric"]["exact"]["max"],
        "9007199254740992"
    );
}

#[test]
fn sentinels_never_enter_a_full_reservoir() {
    let count = dataprof_core::COLUMN_SAMPLE_CAPACITY + 128;
    let input = format!("v\n{}", "-200.00\n1\n2\n3\n".repeat(count));
    let (cols, stats, ..) = analyze_csv_from_reader_with_options(
        input.as_bytes(),
        &Default::default(),
        &options(NullValues::add(["-2E2"])),
    )
    .unwrap();
    let sample = stats.get_column_stats("v").unwrap().sample_values();
    assert_eq!(sample.len(), dataprof_core::COLUMN_SAMPLE_CAPACITY);
    assert!(sample.iter().all(|v| matches!(v.as_str(), "1" | "2" | "3")));
    assert_eq!(cols[0].null_count, count);
}

#[test]
fn materialized_slice_filters_before_numeric_statistics() {
    let values: Vec<_> = numbers("-200\n-200.0\n")
        .lines()
        .skip(1)
        .map(str::to_owned)
        .collect();
    let result = dataprof::analyze_column_with_analysis_options(
        "v",
        &values,
        &options(NullValues::add(["-200"])),
    );
    assert_eq!(
        column(&result),
        column(&csv(&numbers("NA\nNA\n"), Default::default()).column_profiles[0])
    );
}

#[test]
fn short_fields_keys_pairs_and_merge_keep_their_positions() {
    use dataprof::{SamplingStrategy, StopCondition};
    let f = file(".csv", "id,v\n1,\n1\n1,NA\n1,ND\n1,?\n");
    for sampling in [
        SamplingStrategy::None,
        SamplingStrategy::Reservoir { size: 10 },
    ] {
        let r = Profiler::new()
            .engine(EngineType::Incremental)
            .csv_flexible(true)
            .sampling(sampling)
            .stop_when(StopCondition::MaxRows(4))
            .null_values(NullValues::replace(["ND"]))
            .unique_keys(vec![vec!["v".into()]])
            .analyze_file(f.path())
            .unwrap();
        assert_eq!(r.column_profiles[1].total_count, 4);
        assert_eq!(r.column_profiles[1].null_count, 2);
        assert_eq!(r.composite_keys.as_ref().unwrap()[0].rows_counted, 2);
        assert_eq!(metrics(&r)["uniqueness"]["duplicate_rows"], 0);
        assert_eq!(metrics(&r)["completeness"]["complete_records_ratio"], 50.0);
    }
    let text = "v,start_date,end_date\n-200,2025-01-03,2025-01-01\n4,2025-01-02,2025-01-01\n";
    let f = file(".csv", text);
    let r = Profiler::new()
        .positive_columns(vec!["v".into()])
        .temporal_pairs(vec![("start_date".into(), "end_date".into())])
        .null_values(NullValues::add(["-200", "2025-01-03"]))
        .analyze_file(f.path())
        .unwrap();
    let binding = r
        .semantic_hint_bindings
        .iter()
        .find(|b| b.column == "v")
        .unwrap();
    assert_eq!((binding.checked_values, binding.matched_values), (1, 1));
    let t = &metrics(&r)["timeliness"];
    assert_eq!(t["temporal_pairs_checked"], 1);
    assert_eq!(t["temporal_violations"], 1);
    let chunk = |v: &str| {
        analyze_csv_from_reader_with_options(
            format!("v\n{v}\n").as_bytes(),
            &Default::default(),
            &options(NullValues::add(["ND"])),
        )
        .unwrap()
        .1
    };
    let mut left = chunk("ND");
    left.merge(chunk("NA"));
    left.merge(chunk("ok"));
    assert_eq!(left.get_column_stats("v").unwrap().null_count, 2);
    assert_eq!(left.row_completeness_summary().unwrap().complete_rows, 1);
}

#[cfg(feature = "arrow")]
fn batch(values: impl arrow::array::Array + 'static) -> arrow::record_batch::RecordBatch {
    arrow::record_batch::RecordBatch::try_from_iter([(
        "v",
        std::sync::Arc::new(values) as arrow::array::ArrayRef,
    )])
    .unwrap()
}

#[cfg(feature = "arrow")]
fn typed(sentinel: Option<i64>) -> arrow::record_batch::RecordBatch {
    batch(arrow::array::Int64Array::from_iter(
        (1..=20).map(Some).chain([sentinel, sentinel]),
    ))
}

#[cfg(feature = "arrow")]
#[test]
fn arrow_kernels_keys_and_fingerprints_share_validity() {
    use arrow::array::{
        Decimal128Array, Float32Array, Float64Array, Int64Array, LargeStringArray, StringArray,
    };
    use dataprof_parquet::RecordBatchAnalyzer;
    let inspect = |b: arrow::record_batch::RecordBatch, values: NullValues| {
        let opt = options(values).with_unique_keys(vec![vec!["v".into()]]);
        let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&opt);
        let mid = b.num_rows() / 2;
        for piece in [b.slice(0, mid), b.slice(mid, b.num_rows() - mid)] {
            analyzer.process_batch(&piece).unwrap();
        }
        let profile = analyzer.to_profiles(false, false, None).remove(0);
        assert_eq!(
            analyzer.composite_key_summaries().unwrap()[0].rows_skipped_all_null,
            profile.null_count
        );
        assert_eq!(
            analyzer.row_completeness_summary().unwrap().complete_rows,
            b.num_rows() - profile.null_count
        );
        column(&profile)
    };
    let raw = inspect(typed(Some(-200)), Default::default());
    assert_eq!(raw["null_count"], 0);
    assert_eq!(raw["stats"]["Numeric"]["mean"], -8.6364);
    assert_eq!(raw["stats"]["Numeric"]["outlier_count"], 2);
    let control = inspect(typed(None), Default::default());
    assert_eq!(
        inspect(typed(Some(-200)), NullValues::add(["-2e2"])),
        control
    );
    for values in [
        batch(Float32Array::from(vec![
            Some(-200.),
            Some(1.),
            Some(f32::NAN),
            None,
        ])),
        batch(Float64Array::from(vec![
            Some(-200.),
            Some(1.),
            Some(f64::NAN),
            None,
        ])),
        batch(
            Decimal128Array::from(vec![Some(-20000), Some(100), Some(-20000), None])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        ),
    ] {
        let result = inspect(values, NullValues::replace(["-200.00"]));
        assert_eq!(result["null_count"], 3);
        assert_eq!(result["stats"]["Numeric"]["min"], 1.0);
    }
    let sentinel = "123456789012345678901234567890123456789123";
    let coefficient = format!("{sentinel}00")
        .parse::<arrow::datatypes::i256>()
        .unwrap();
    let wide = arrow::array::Decimal256Array::from(vec![
        coefficient,
        arrow::datatypes::i256::from_i128(100),
    ])
    .with_precision_and_scale(48, 2)
    .unwrap();
    let result = inspect(batch(wide), NullValues::add([sentinel]));
    assert_eq!(result["null_count"], 1);
    assert_eq!(result["stats"]["Numeric"]["max"], 1.0);
    let big = inspect(
        batch(Int64Array::from(vec![9007199254740992, 9007199254740993])),
        NullValues::add(["9007199254740993"]),
    );
    assert_eq!(big["stats"]["Numeric"]["exact"]["max"], "9007199254740992");
    let v = vec!["NA", " ND ", "-", "?", "n.d.", "nd", "", "  ", "ok"];
    for (values, _) in cases() {
        let control = column(&csv(CSV, values.clone()).column_profiles[0]);
        for b in [
            batch(StringArray::from(v.clone())),
            batch(LargeStringArray::from(v.clone())),
        ] {
            assert_eq!(inspect(b, values.clone()), control);
        }
    }
}

#[cfg(feature = "arrow")]
#[test]
fn standalone_arrays_and_struct_parent_evidence_use_effective_tokens() {
    use arrow::array::{Array, Int64Array, StringArray};
    use arrow::buffer::NullBuffer;
    use dataprof_parquet::{RecordBatchAnalyzer, record_batch_analyzer::ColumnAnalyzer};
    let values = NullValues::default().with_column("v", NullValues::replace(["-2e2"]));
    let input = Int64Array::from(vec![Some(-200), None, Some(1)]);
    let mut analyzer =
        ColumnAnalyzer::new_with_options("v", input.data_type(), &options(values.clone())).unwrap();
    analyzer.process_array(&input).unwrap();
    let profile = analyzer.to_column_profile("v".into(), false, false, None, &Default::default());
    assert_eq!(profile.null_count, 2);
    assert_eq!(column(&profile)["stats"]["Numeric"]["min"], 1.0);

    let data = batch(StringArray::from(vec!["-200", "NA", ""]));
    for (mask, changes) in [
        (vec![false, true, true], false),
        (vec![true, false, true], true),
    ] {
        let mut analyzer = RecordBatchAnalyzer::new().null_values(values.clone());
        let masked = analyzer
            .mask_struct_parent_nulls(&data, &NullBuffer::from(mask))
            .unwrap();
        analyzer.process_batch(&masked).unwrap();
        assert_eq!(analyzer.column_missing_count("v"), Some(1));
        assert_eq!(
            analyzer.to_profiles(false, false, None)[0].null_count,
            1 + usize::from(changes)
        );
        assert_eq!(
            analyzer.into_struct_parent_null_columns().contains("v"),
            changes
        );
    }
    assert_eq!(data.column(0).null_count(), 0);
}

#[cfg(feature = "parquet")]
fn parquet_bytes(input: arrow::record_batch::RecordBatch) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(&mut bytes, input.schema(), None).unwrap();
    writer.write(&input).unwrap();
    writer.close().unwrap();
    bytes
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_file_and_buffer_match_typed_null_control() {
    let profile = |b, values: NullValues| {
        let data = parquet_bytes(b);
        let f = file(".parquet", &data);
        let local = Profiler::new()
            .null_values(values.clone())
            .analyze_file(f.path())
            .unwrap();
        let buffered = dataprof::analyze_parquet_bytes_with_options(
            data.into(),
            "file",
            &dataprof::ParquetConfig::batch_size(3),
            &options(values),
        )
        .unwrap();
        assert_eq!(
            column(&local.column_profiles[0]),
            column(&buffered.column_profiles[0])
        );
        assert_eq!(metrics(&local), metrics(&buffered));
        local
    };
    assert_numeric(&profile(typed(Some(-200)), NullValues::default()), false);
    let control = profile(typed(None), Default::default());
    assert_numeric(&control, true);
    let configured = profile(
        typed(Some(-200)),
        NullValues::default().with_column("v", NullValues::add(["-200.0"])),
    );
    assert_numeric(&configured, true);
    assert_eq!(
        column(&configured.column_profiles[0]),
        column(&control.column_profiles[0])
    );
    assert_eq!(metrics(&configured), metrics(&control));
    for (values, count) in cases() {
        let r = profile(
            batch(arrow::array::StringArray::from(vec![
                "NA", " ND ", "-", "?", "n.d.", "nd", "", "  ", "ok",
            ])),
            values.clone(),
        );
        assert_eq!(r.column_profiles[0].null_count, count);
        assert_eq!(
            column(&r.column_profiles[0]),
            column(&csv(CSV, values).column_profiles[0])
        );
    }
}

#[cfg(feature = "async-streaming")]
#[tokio::test]
async fn async_files_and_byte_chunks_preserve_absence() {
    use dataprof::{AsyncSourceInfo, BytesSource, ChunkSize, FileFormat};
    for (suffix, format, data) in [
        (".csv", FileFormat::Csv, CSV.to_owned()),
        (".json", FileFormat::Json, JSON.to_owned()),
        (".jsonl", FileFormat::Jsonl, jsonl()),
    ] {
        let f = file(suffix, &data);
        for (values, _) in cases() {
            let expected = csv(CSV, values.clone());
            let profiler = Profiler::new()
                .chunk_size(ChunkSize::Fixed(8))
                .null_values(values);
            let source = BytesSource::new(
                data.clone().into(),
                AsyncSourceInfo::new("bytes", format.clone()),
            );
            for report in [
                profiler.profile_file(f.path()).await.unwrap(),
                profiler.profile_stream(source).await.unwrap(),
            ] {
                assert_eq!(
                    column(&report.column_profiles[0]),
                    column(&expected.column_profiles[0])
                );
                assert_eq!(metrics(&report), metrics(&expected));
            }
        }
    }
    for (format, data) in [
        (FileFormat::Csv, "id,v\n1,\n1\n1,NA\n1,\n"),
        (
            FileFormat::Jsonl,
            "{\"id\":1}\n{\"id\":1,\"v\":\"\"}\n{\"id\":1,\"v\":\"NA\"}\n{\"id\":1,\"v\":null}\n",
        ),
    ] {
        let source = BytesSource::new(
            data.as_bytes().into(),
            AsyncSourceInfo::new("chunks", format.clone()),
        );
        let r = Profiler::new()
            .chunk_size(ChunkSize::Fixed(7))
            .csv_flexible(true)
            .null_values(NullValues::typed_only())
            .profile_stream(source)
            .await
            .unwrap();
        assert_eq!(
            r.column_profiles[1].null_count,
            if format == FileFormat::Csv { 1 } else { 2 }
        );
        assert_eq!(metrics(&r)["uniqueness"]["duplicate_rows"], 1);
    }
}

#[cfg(feature = "parquet-async")]
#[tokio::test]
async fn parquet_async_range_and_buffer_use_the_same_decision() {
    use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
    let data = parquet_bytes(typed(Some(-200)));
    let url = super::remote_parquet_versions::serve_parquet(data.clone());
    let source = BytesSource::new(
        data.into(),
        AsyncSourceInfo::new("input.parquet", FileFormat::Parquet),
    );
    let profiler = Profiler::new()
        .null_values(NullValues::default().with_column("v", NullValues::add(["-200"])));
    let a = profiler.profile_stream(source).await.unwrap();
    let b = profiler.profile_url(&url).await.unwrap();
    assert_numeric(&a, true);
    assert_numeric(&b, true);
    assert_eq!(metrics(&a), metrics(&b));
}

#[cfg(feature = "arrow")]
#[test]
fn aligned_quality_fallback_skips_configured_dates_and_arrow_nulls() {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof::{DataFrameLibrary, DataSource, ExecutionMetadata};
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_runtime::ReportAssembler;

    let mut fields = vec![
        Field::new("alpha_start", DataType::Utf8, true),
        Field::new("beta_end", DataType::Utf8, true),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![
            Some("2024-01-03"),
            Some("2024-01-02"),
            None,
            Some("2025-01-01"),
        ])),
        Arc::new(StringArray::from(vec![
            Some("2024-01-01"),
            Some("2024-01-01"),
            Some("2021-01-01"),
            None,
        ])),
    ];
    // More candidate pairs than the streaming tracker holds. Only the two
    // date columns qualify, so row comparison falls back to the quality values.
    for i in 0..16 {
        fields.push(Field::new(format!("s{i}_start"), DataType::Utf8, false));
        fields.push(Field::new(format!("e{i}_end"), DataType::Utf8, false));
        arrays.push(Arc::new(StringArray::from(vec!["x"; 4])));
        arrays.push(Arc::new(StringArray::from(vec!["x"; 4])));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();

    let opt = options(NullValues::replace(["2024-01-03"]));
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&opt);
    analyzer.initialize_schema(schema.as_ref()).unwrap();
    analyzer.process_batch(&batch).unwrap();

    let mut aligned_data = std::collections::HashMap::new();
    let mut aligned_validity = std::collections::HashMap::new();
    for (idx, field) in schema.fields().iter().enumerate() {
        let matcher = opt.null_values().for_column(field.name());
        let col = batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut values = Vec::with_capacity(batch.num_rows());
        let mut valid = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let present = arrow::array::Array::is_valid(col, row)
                && matcher
                    .as_present(dataprof_core::ingested::IngestedCell::Present {
                        value: col.value(row),
                        kind: dataprof_core::ingested::CellKind::Text,
                    })
                    .is_some();
            if present {
                values.push(col.value(row).to_string());
                valid.push(true);
            } else {
                values.push(String::new());
                valid.push(false);
            }
        }
        aligned_data.insert(field.name().clone(), values);
        aligned_validity.insert(field.name().clone(), valid);
    }

    let r = ReportAssembler::new(
        DataSource::DataFrame {
            name: "arrow_fallback".to_string(),
            source_library: DataFrameLibrary::PyArrow,
            row_count: batch.num_rows(),
            column_count: batch.num_columns(),
            memory_bytes: None,
            columns_declared: Some(true),
        },
        ExecutionMetadata::new(batch.num_rows(), batch.num_columns(), 0),
    )
    .columns(analyzer.to_profiles(false, false, None))
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_composite_keys(analyzer.composite_key_summaries().unwrap())
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_aligned_quality_data(aligned_data, aligned_validity)
    .with_lexical_tallies(analyzer.lexical_tallies())
    .with_timeliness_tallies(analyzer.timeliness_tallies())
    .with_analysis_options(&opt)
    .build();

    let t = &metrics(&r)["timeliness"];
    assert_eq!(t["temporal_pairs_checked"], 1);
    assert_eq!(t["temporal_violations"], 1);
    assert_eq!(t["date_values_checked"], 5);
}

#[test]
fn retained_nan_text_keeps_its_key() {
    let f = file(".csv", "v\nNaN\nNaN\nok\n");
    let r = Profiler::new()
        .null_values(NullValues::typed_only())
        .unique_keys(vec![vec!["v".into()]])
        .analyze_file(f.path())
        .unwrap();
    assert_eq!(r.column_profiles[0].null_count, 0);
    let keys = serde_json::to_value(&r).unwrap()["composite_keys"][0].clone();
    assert_eq!(keys["rows_skipped_all_null"], 0, "{keys}");
    assert_eq!(keys["repeated_rows"], 1, "{keys}");
}

/// The default vocabulary keeps the default decision for every scalar kind,
/// and a configured one still treats a NaN spelling of a typed number, such
/// as a PostgreSQL NUMERIC NaN, as missing.
#[test]
fn typed_cells_keep_the_default_decision_and_typed_nan() {
    use dataprof_core::ingested::{CellKind, IngestedCell};
    for (value, kind) in [
        ("NaN", CellKind::Decimal),
        ("", CellKind::OtherScalar),
        ("NA", CellKind::OtherScalar),
    ] {
        let cell = IngestedCell::Present { value, kind };
        assert_eq!(cell.as_default_present(), None);
        assert_eq!(
            NullValues::default().for_column("v").as_present(cell),
            None,
            "{value:?} {kind:?}"
        );
    }
    let nan = IngestedCell::Present {
        value: "NaN",
        kind: CellKind::Decimal,
    };
    assert_eq!(
        NullValues::add(["ND"]).for_column("v").as_present(nan),
        None
    );
}

#[test]
fn a_column_named_star_takes_its_own_rule() {
    let literal = csv(
        "*,b\nND,ND\n",
        NullValues::default().with_column("*", NullValues::replace(["ND"])),
    );
    assert_eq!(literal.column_profiles[0].null_count, 1);
    assert_eq!(literal.column_profiles[1].null_count, 0);
    let fallback = csv(
        "*,b\nND,ND\n",
        NullValues::from_columns([("*", NullValues::add(["ND"]))]),
    );
    assert_eq!(fallback.column_profiles[1].null_count, 1);
}

fn absent_override() -> NullValues {
    NullValues::default().with_column("unknown", NullValues::add(["ND"]))
}

/// Progress events seen before the error. The header fixes a CSV schema, so
/// a rule for an absent column fails before the schema is announced or any
/// row is profiled.
fn progress_events() -> (
    std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    impl Fn(dataprof::ProgressEvent) + Send + Sync + 'static,
) {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    (seen, move |event: dataprof::ProgressEvent| {
        let name = format!("{event:?}");
        let name = name.split([' ', '{', '(']).next().unwrap_or_default();
        sink.lock().unwrap().push(name.to_owned());
    })
}

fn assert_rejected_before_rows(
    error: dataprof::DataProfilerError,
    seen: &std::sync::Mutex<Vec<String>>,
) {
    assert!(
        error.to_string().contains("absent from the source"),
        "{error}"
    );
    let seen = seen.lock().unwrap();
    assert!(
        !seen
            .iter()
            .any(|event| event == "SchemaDetected" || event == "ChunkProcessed"),
        "{seen:?}"
    );
}

#[test]
fn incremental_csv_rejects_an_absent_override_at_the_header() {
    let f = file(".csv", "v\nok\n");
    let (seen, callback) = progress_events();
    let error = Profiler::new()
        .engine(EngineType::Incremental)
        .on_progress(callback)
        .null_values(absent_override())
        .analyze_file(f.path())
        .unwrap_err();
    assert_rejected_before_rows(error, &seen);
}

#[cfg(feature = "async-streaming")]
#[tokio::test]
async fn async_csv_rejects_an_absent_override_at_the_header() {
    use dataprof::{AsyncSourceInfo, BytesSource, FileFormat};
    let source = BytesSource::new(
        b"v\nok\n".to_vec().into(),
        AsyncSourceInfo::new("bytes", FileFormat::Csv),
    );
    let (seen, callback) = progress_events();
    let error = Profiler::new()
        .on_progress(callback)
        .null_values(absent_override())
        .profile_stream(source)
        .await
        .unwrap_err();
    assert_rejected_before_rows(error, &seen);
}

#[cfg(feature = "arrow")]
#[test]
fn a_later_batch_in_another_type_is_profiled_in_the_first_type() {
    use arrow::array::{BooleanArray, StringArray};
    use dataprof_parquet::RecordBatchAnalyzer;
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer
        .process_batch(&batch(BooleanArray::from(vec![true, false])))
        .unwrap();
    analyzer
        .process_batch(&batch(StringArray::from(vec!["true", "true"])))
        .unwrap();
    let profile = analyzer.to_profiles(false, false, None).remove(0);
    let doc = column(&profile);
    assert_eq!(doc["stats"]["Boolean"]["true_count"], 3, "{doc}");
}

#[cfg(feature = "parquet")]
#[test]
fn an_empty_projection_keeps_a_valid_override() {
    let f = file(".parquet", parquet_bytes(typed(None)));
    let report = Profiler::new()
        .columns(vec![])
        .null_values(NullValues::default().with_column("v", NullValues::add(["-200"])))
        .analyze_file(f.path());
    assert!(report.is_ok(), "{report:?}");
}
