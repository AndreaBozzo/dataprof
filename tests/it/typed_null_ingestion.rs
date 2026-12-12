//! Guards that source-declared nulls (SQL NULL, JSON null, Arrow null,
//! missing keys, short CSV rows, float NaN, struct parent nulls) survive
//! ingestion distinct from explicitly present empty strings and text null
//! markers, with default reports unchanged (#846 step 1).

use std::io::Cursor;

use dataprof::{
    CsvParserConfig, JsonParserConfig, analyze_csv_from_reader, analyze_json_from_reader,
};

#[test]
fn json_and_jsonl_keep_null_and_missing_keys_distinct_from_empty_and_null_text() {
    let json_array = r#"[
        {"a": 1, "v": null},
        {"a": 2, "v": "null"},
        {"a": 3, "v": ""},
        {"a": 4},
        {"a": 5, "v": "ok", "late": ""}
    ]"#;
    let jsonl = "\
        {\"a\": 1, \"v\": null}\n\
        {\"a\": 2, \"v\": \"null\"}\n\
        {\"a\": 3, \"v\": \"\"}\n\
        {\"a\": 4}\n\
        {\"a\": 5, \"v\": \"ok\", \"late\": \"\"}\n";

    for (label, payload, config) in [
        ("json", json_array, JsonParserConfig::json_document()),
        ("jsonl", jsonl, JsonParserConfig::jsonl()),
    ] {
        let (profiles, stats, rows_read, malformed, _) =
            analyze_json_from_reader(Cursor::new(payload), &config).expect(label);
        assert_eq!((rows_read, malformed), (5, 0), "{label}");

        let v = stats.get_column_stats("v").expect("column v");
        assert_eq!(v.count, 5, "{label}");
        // Row 1 (`null`) and row 4 (absent key) are missing; `"null"`, `""`,
        // and `"ok"` are present.
        assert_eq!(v.missing_count(), 2, "{label}");
        assert_eq!(v.present_count(), 3, "{label}");
        // Default common_markers report is unchanged.
        assert_eq!(v.null_count, 4, "{label}");

        let late = stats.get_column_stats("late").expect("late column");
        assert_eq!(late.count, 5, "{label}");
        assert_eq!(late.missing_count(), 4, "{label}");
        assert_eq!(late.present_count(), 1, "{label}");
        assert_eq!(late.null_count, 5, "{label}");

        // Late key invalidated prior rows for both typed and default completeness.
        let typed = stats
            .typed_row_completeness_summary()
            .expect("typed completeness");
        assert_eq!((typed.complete_rows, typed.rows_checked), (1, 5), "{label}");
        let default = stats
            .row_completeness_summary()
            .expect("default completeness");
        assert_eq!(
            (default.complete_rows, default.rows_checked),
            (0, 5),
            "{label}"
        );

        let profile_v = profiles.iter().find(|p| p.name == "v").expect("profile v");
        assert_eq!(
            (profile_v.total_count, profile_v.null_count),
            (5, 4),
            "{label}"
        );
    }
}

#[test]
fn standard_csv_keeps_explicit_blank_distinct_from_short_row() {
    let csv = "a,b\n1,\n2\n3,ok\n";
    let config = CsvParserConfig {
        flexible: true,
        ..CsvParserConfig::default()
    };
    let (profiles, stats, rows_read, _) =
        analyze_csv_from_reader(Cursor::new(csv), &config).expect("standard CSV");
    assert_eq!(rows_read, 3);

    let b = stats.get_column_stats("b").expect("column b");
    assert_eq!(b.count, 3);
    assert_eq!(b.missing_count(), 1, "short row field is missing");
    assert_eq!(b.present_count(), 2, "explicit blank and 'ok' are present");
    assert_eq!(b.null_count, 2, "default null_count unchanged");

    let typed = stats
        .typed_row_completeness_summary()
        .expect("typed completeness");
    assert_eq!((typed.complete_rows, typed.rows_checked), (2, 3));
    let default = stats
        .row_completeness_summary()
        .expect("default completeness");
    assert_eq!((default.complete_rows, default.rows_checked), (1, 3));

    let profile_b = profiles.iter().find(|p| p.name == "b").expect("profile b");
    assert_eq!((profile_b.total_count, profile_b.null_count), (3, 2));
}

#[cfg(feature = "arrow")]
#[test]
fn arrow_batches_preserve_typed_validity_across_strings_dictionaries_nulls_floats_and_structs() {
    use std::sync::Arc;

    use arrow::array::{
        Array, DictionaryArray, Float64Array, Int32Array, NullArray, RunArray, StringArray,
        StructArray,
    };
    use arrow::buffer::NullBuffer;
    use arrow::datatypes::{DataType, Field, Fields, Int32Type, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof_parquet::{RecordBatchAnalyzer, struct_array_into_parts};

    // 1. Plain Utf8: Arrow null vs explicit "" vs "NA" vs "ok".
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![
            None,
            Some(""),
            Some("NA"),
            Some("ok"),
        ]))],
    )
    .unwrap();
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer.initialize_schema(&schema).unwrap();
    analyzer.process_batch(&batch).unwrap();
    assert_eq!(analyzer.column_missing_count("s"), Some(1));
    assert_eq!(analyzer.column_present_count("s"), Some(3));
    let typed = analyzer
        .typed_row_completeness_summary()
        .expect("typed completeness");
    assert_eq!((typed.complete_rows, typed.rows_checked), (3, 4));
    let default = analyzer
        .row_completeness_summary()
        .expect("default completeness");
    assert_eq!((default.complete_rows, default.rows_checked), (1, 4));
    let profiles = analyzer.to_profiles(false, false, None);
    assert_eq!((profiles[0].total_count, profiles[0].null_count), (4, 3));

    // 2. Dictionary array with a null key AND a key referencing a null value vs "".
    let dict_values = StringArray::from(vec![Some(""), None, Some("ok")]);
    let dict_keys = Int32Array::from(vec![Some(0), Some(1), None, Some(2)]);
    let dict = DictionaryArray::<Int32Type>::try_new(dict_keys, Arc::new(dict_values)).unwrap();
    let dict_schema = Arc::new(Schema::new(vec![Field::new(
        "d",
        dict.data_type().clone(),
        true,
    )]));
    let dict_batch = RecordBatch::try_new(dict_schema.clone(), vec![Arc::new(dict)]).unwrap();
    let mut dict_analyzer = RecordBatchAnalyzer::new();
    dict_analyzer.initialize_schema(&dict_schema).unwrap();
    dict_analyzer.process_batch(&dict_batch).unwrap();
    assert_eq!(dict_analyzer.column_missing_count("d"), Some(2));
    assert_eq!(dict_analyzer.column_present_count("d"), Some(2));
    let dict_typed = dict_analyzer
        .typed_row_completeness_summary()
        .expect("dict typed completeness");
    assert_eq!((dict_typed.complete_rows, dict_typed.rows_checked), (2, 4));
    let dict_profiles = dict_analyzer.to_profiles(false, false, None);
    assert_eq!(
        (dict_profiles[0].total_count, dict_profiles[0].null_count),
        (4, 3)
    );

    // 3. All-null NullArray.
    let null_schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Null, true)]));
    let null_batch =
        RecordBatch::try_new(null_schema.clone(), vec![Arc::new(NullArray::new(3))]).unwrap();
    let mut null_analyzer = RecordBatchAnalyzer::new();
    null_analyzer.initialize_schema(&null_schema).unwrap();
    null_analyzer.process_batch(&null_batch).unwrap();
    assert_eq!(null_analyzer.column_missing_count("n"), Some(3));
    assert_eq!(null_analyzer.column_present_count("n"), Some(0));
    let null_typed = null_analyzer
        .typed_row_completeness_summary()
        .expect("null typed completeness");
    assert_eq!((null_typed.complete_rows, null_typed.rows_checked), (0, 3));

    // 4. Float64 null and NaN vs finite.
    let float_schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, true)]));
    let float_batch = RecordBatch::try_new(
        float_schema.clone(),
        vec![Arc::new(Float64Array::from(vec![
            None,
            Some(f64::NAN),
            Some(1.5),
        ]))],
    )
    .unwrap();
    let mut float_analyzer = RecordBatchAnalyzer::new();
    float_analyzer.initialize_schema(&float_schema).unwrap();
    float_analyzer.process_batch(&float_batch).unwrap();
    assert_eq!(float_analyzer.column_missing_count("f"), Some(2));
    assert_eq!(float_analyzer.column_present_count("f"), Some(1));
    let float_typed = float_analyzer
        .typed_row_completeness_summary()
        .expect("float typed completeness");
    assert_eq!(
        (float_typed.complete_rows, float_typed.rows_checked),
        (1, 3)
    );

    // 4b. NaN read through a dictionary and a run-end encoding, without a
    // dense copy of either column.
    let encoded: [(&str, Arc<dyn Array>); 2] = [
        (
            "dict_f",
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![1, 0, 1]),
                    Arc::new(Float64Array::from(vec![f64::NAN, 1.5])),
                )
                .unwrap(),
            ),
        ),
        (
            "ree_f",
            Arc::new(
                RunArray::<Int32Type>::try_new(
                    &Int32Array::from(vec![2, 3]),
                    &Float64Array::from(vec![1.5, f64::NAN]),
                )
                .unwrap(),
            ),
        ),
    ];
    for (name, column) in encoded {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            column.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.initialize_schema(&schema).unwrap();
        analyzer.process_batch(&batch).unwrap();
        let typed = analyzer
            .typed_row_completeness_summary()
            .expect("encoded typed completeness");
        assert_eq!((typed.complete_rows, typed.rows_checked), (2, 3), "{name}");
    }

    // 5. Struct parent null over non-null child "" and "ok".
    let struct_fields = Fields::from(vec![Field::new("s", DataType::Utf8, false)]);
    let child = Arc::new(StringArray::from(vec!["ok", "", "masked"]));
    let parent_nulls = NullBuffer::from(vec![true, true, false]);
    let struct_array = StructArray::new(struct_fields, vec![child], Some(parent_nulls));
    let (raw_batch, row_nulls) = struct_array_into_parts(&struct_array).unwrap();
    let row_nulls = row_nulls.expect("parent has a null row");
    let mut struct_analyzer = RecordBatchAnalyzer::new();
    let masked = struct_analyzer
        .mask_struct_parent_nulls(&raw_batch, &row_nulls)
        .unwrap();
    struct_analyzer
        .initialize_schema(masked.schema().as_ref())
        .unwrap();
    struct_analyzer.process_batch(&masked).unwrap();
    // Row 0 ("ok") and row 1 ("") are present; row 2 is masked by parent null.
    assert_eq!(struct_analyzer.column_missing_count("s"), Some(1));
    assert_eq!(struct_analyzer.column_present_count("s"), Some(2));
    let struct_typed = struct_analyzer
        .typed_row_completeness_summary()
        .expect("struct typed completeness");
    assert_eq!(
        (struct_typed.complete_rows, struct_typed.rows_checked),
        (2, 3)
    );
    let struct_profiles = struct_analyzer.to_profiles(false, false, None);
    assert_eq!(
        (
            struct_profiles[0].total_count,
            struct_profiles[0].null_count
        ),
        (3, 2)
    );
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_connector_preserves_sql_null_across_decoding_projection_and_batches() {
    use dataprof::NullTokenSet;
    use dataprof_core::AnalysisOptions;
    use dataprof_core::ingested::{CellKind, CellTag, MissingReason};
    use dataprof_db::{
        DatabaseConfig, DatabaseConnector, SqliteConnector, analyze_database_with_options,
    };
    use sqlx::sqlite::SqlitePoolOptions;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("typed_nulls.sqlite");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let setup = SqlitePoolOptions::new().connect(&url).await.unwrap();
    sqlx::query("CREATE TABLE items (id INTEGER, v TEXT, raw BLOB)")
        .execute(&setup)
        .await
        .unwrap();
    let values: [Option<&str>; 8] = [
        None,
        Some(""),
        Some(" "),
        Some("NA"),
        Some("None"),
        Some("null"),
        Some("N/A"),
        Some("ok"),
    ];
    for (idx, value) in values.iter().enumerate() {
        let blob: Option<&[u8]> = if idx == 0 { None } else { Some(b"\x01\x02") };
        sqlx::query("INSERT INTO items (id, v, raw) VALUES (?, ?, ?)")
            .bind(idx as i64)
            .bind(value)
            .bind(blob)
            .execute(&setup)
            .await
            .unwrap();
    }
    setup.close().await;

    let mut connector = SqliteConnector::new(DatabaseConfig {
        connection_string: url.clone(),
        batch_size: 2,
        load_credentials_from_env: false,
        ..Default::default()
    })
    .unwrap();
    connector.connect().await.unwrap();

    let batch_cols = connector
        .profile_query("SELECT id, v, raw FROM items ORDER BY id")
        .await
        .unwrap();
    let stream_cols = connector
        .profile_query_streaming("SELECT id, v, raw FROM items ORDER BY id", 2)
        .await
        .unwrap();

    for (label, cols) in [("batch", &batch_cols), ("streaming", &stream_cols)] {
        let v = cols.cells("v").expect("column v");
        assert_eq!(v.len(), 8, "{label}");
        assert_eq!(v.missing_count(), 1, "{label}: only SQL NULL is missing");
        assert_eq!(v.present_count(), 7, "{label}: all 7 strings are present");
        assert_eq!(
            v.get(0).and_then(|c| c.missing_reason()),
            Some(MissingReason::Null),
            "{label}"
        );
        for (row, value) in values.iter().enumerate().skip(1) {
            assert_eq!(
                v.get(row).and_then(|c| c.as_present_with_kind()),
                Some((value.unwrap(), CellKind::Text)),
                "{label} row {row}"
            );
        }

        // Binary values stay distinct from SQL NULL internally.
        let raw = cols.cells("raw").expect("column raw");
        assert_eq!(raw.tag(0), Some(CellTag::Null), "{label}");
        assert_eq!(raw.tag(1), Some(CellTag::UnsupportedBinary), "{label}");
    }

    // Projection preserves per-cell presence.
    let mut projected = stream_cols.clone();
    projected.retain_names(&["v".to_string()]);
    let v_proj = projected.cells("v").expect("projected v");
    assert_eq!((v_proj.missing_count(), v_proj.present_count()), (1, 7));

    // Batch concatenation preserves presence across batches.
    let mut first = connector
        .profile_query("SELECT id, v FROM items WHERE id < 4 ORDER BY id")
        .await
        .unwrap();
    let second = connector
        .profile_query("SELECT id, v FROM items WHERE id >= 4 ORDER BY id")
        .await
        .unwrap();
    first.extend_from(&second).unwrap();
    let v_concat = first.cells("v").expect("concatenated v");
    assert_eq!((v_concat.missing_count(), v_concat.present_count()), (1, 7));

    // Empty result preserves zero missing / zero present cells.
    let empty = connector
        .profile_query_streaming("SELECT id, v FROM items WHERE 1 = 0", 2)
        .await
        .unwrap();
    let v_empty = empty.cells("v").expect("empty v");
    assert_eq!(
        (
            v_empty.len(),
            v_empty.missing_count(),
            v_empty.present_count()
        ),
        (0, 0, 0)
    );

    connector.disconnect().await.unwrap();

    // Default end-to-end database report stays unchanged under common_markers.
    let report = analyze_database_with_options(
        DatabaseConfig {
            connection_string: url,
            batch_size: 2,
            load_credentials_from_env: false,
            ..Default::default()
        },
        "SELECT v FROM items ORDER BY id",
        &AnalysisOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.execution.rows_processed, 8);
    assert_eq!(report.column_profiles[0].total_count, 8);
    assert_eq!(report.column_profiles[0].null_count, 7);
    assert_eq!(
        report.metric_semantics.and_then(|s| s.null_tokens),
        Some(NullTokenSet::CommonMarkers)
    );
}

/// The temporal-pair fallback, reached when the row tracker drops a pair past
/// its cap, compares two columns only while their quality values line up row
/// by row. SQL NULL must keep its row there, or a pair with a NULL on either
/// side goes unchecked.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_temporal_pair_fallback_keeps_rows_with_sql_null() {
    use dataprof_core::AnalysisOptions;
    use dataprof_db::{DatabaseConfig, analyze_database_with_options};
    use sqlx::sqlite::SqlitePoolOptions;

    // 17 start and 17 end names with no shared stem cross the tracker's
    // 256-pair cap, so the one date pair falls back to the quality values.
    let fillers: Vec<String> = (1..=16)
        .flat_map(|i| [format!("s{i:02}_start"), format!("e{i:02}_end")])
        .collect();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pair_fallback.sqlite");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let setup = SqlitePoolOptions::new().connect(&url).await.unwrap();
    let filler_decl: String = fillers.iter().map(|f| format!(", {f} TEXT")).collect();
    sqlx::query(::sqlx::AssertSqlSafe(format!(
        "CREATE TABLE spans (id INTEGER, alpha_start TEXT, beta_end TEXT{filler_decl})"
    )))
    .execute(&setup)
    .await
    .unwrap();
    let filler_values = ", 'x'".repeat(fillers.len());
    for (id, start, end) in [
        (0, "'2030-01-01'", "'2020-01-01'"),
        (1, "NULL", "'2021-01-01'"),
        (2, "'2031-01-01'", "NULL"),
    ] {
        sqlx::query(::sqlx::AssertSqlSafe(format!(
            "INSERT INTO spans VALUES ({id}, {start}, {end}{filler_values})"
        )))
        .execute(&setup)
        .await
        .unwrap();
    }
    setup.close().await;

    let report = analyze_database_with_options(
        DatabaseConfig {
            connection_string: url,
            load_credentials_from_env: false,
            ..Default::default()
        },
        "SELECT * FROM spans ORDER BY id",
        &AnalysisOptions::default(),
    )
    .await
    .unwrap();
    let timeliness = report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.timeliness.as_ref())
        .expect("timeliness");
    assert_eq!(timeliness.temporal_pairs_checked, 1);
    assert_eq!(timeliness.temporal_violations, 1);
}

/// An all-NULL query still analyzes every row: the quality input keeps one
/// value per row, so the sample is not judged too small to score.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_all_null_query_keeps_its_rows_as_the_quality_sample() {
    use dataprof_core::AnalysisOptions;
    use dataprof_db::{DatabaseConfig, analyze_database_with_options};
    use sqlx::sqlite::SqlitePoolOptions;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("all_null.sqlite");
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let setup = SqlitePoolOptions::new().connect(&url).await.unwrap();
    sqlx::query("CREATE TABLE gaps (v TEXT)")
        .execute(&setup)
        .await
        .unwrap();
    for _ in 0..12 {
        sqlx::query("INSERT INTO gaps (v) VALUES (NULL)")
            .execute(&setup)
            .await
            .unwrap();
    }
    setup.close().await;

    let report = analyze_database_with_options(
        DatabaseConfig {
            connection_string: url,
            load_credentials_from_env: false,
            ..Default::default()
        },
        "SELECT v FROM gaps",
        &AnalysisOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(report.column_profiles[0].null_count, 12);
    let quality = report.quality.as_ref().expect("quality");
    assert!(!quality.metrics.low_sample_warning);
}
