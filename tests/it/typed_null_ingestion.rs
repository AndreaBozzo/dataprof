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

/// The temporal-pair fallback, reached when the row tracker drops a pair past
/// its cap, compares two columns only while their quality values line up row
/// by row. Typed nulls must keep their row there, or a pair with a null on
/// either side goes unchecked.
#[cfg(feature = "arrow")]
#[test]
fn arrow_temporal_pair_fallback_keeps_rows_with_typed_null() {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof::{AnalysisOptions, DataFrameLibrary, DataSource, ExecutionMetadata};
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_runtime::ReportAssembler;

    // 16 start and 16 end names with no shared stem cross the tracker's
    // 256-pair cap, so the one date pair falls back to the quality values.
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("alpha_start", DataType::Utf8, true),
        Field::new("beta_end", DataType::Utf8, true),
    ];
    let mut arrays: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![0, 1, 2])),
        Arc::new(StringArray::from(vec![
            Some("2030-01-01"),
            None,
            Some("2031-01-01"),
        ])),
        Arc::new(StringArray::from(vec![
            Some("2020-01-01"),
            Some("2021-01-01"),
            None,
        ])),
    ];
    for i in 1..=16 {
        fields.push(Field::new(format!("s{i:02}_start"), DataType::Utf8, false));
        fields.push(Field::new(format!("e{i:02}_end"), DataType::Utf8, false));
        arrays.push(Arc::new(StringArray::from(vec!["x"; 3])));
        arrays.push(Arc::new(StringArray::from(vec!["x"; 3])));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();

    let options = AnalysisOptions::default();
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    analyzer.initialize_schema(schema.as_ref()).unwrap();
    analyzer.process_batch(&batch).unwrap();

    let mut aligned_data = std::collections::HashMap::new();
    let mut aligned_validity = std::collections::HashMap::new();
    for (idx, field) in schema.fields().iter().enumerate() {
        let mut values = Vec::with_capacity(batch.num_rows());
        let mut valid = Vec::with_capacity(batch.num_rows());
        if let Some(col) = batch.column(idx).as_any().downcast_ref::<StringArray>() {
            for row in 0..batch.num_rows() {
                if arrow::array::Array::is_valid(col, row) {
                    values.push(col.value(row).to_string());
                    valid.push(true);
                } else {
                    values.push(String::new());
                    valid.push(false);
                }
            }
        } else if let Some(col) = batch.column(idx).as_any().downcast_ref::<Int64Array>() {
            for row in 0..batch.num_rows() {
                if arrow::array::Array::is_valid(col, row) {
                    values.push(col.value(row).to_string());
                    valid.push(true);
                } else {
                    values.push(String::new());
                    valid.push(false);
                }
            }
        }
        aligned_data.insert(field.name().clone(), values);
        aligned_validity.insert(field.name().clone(), valid);
    }

    let report = ReportAssembler::new(
        DataSource::DataFrame {
            name: "pair_fallback".to_string(),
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
    .with_analysis_options(&options)
    .build();

    let timeliness = report
        .quality
        .as_ref()
        .and_then(|q| q.metrics.timeliness.as_ref())
        .expect("timeliness");
    assert_eq!(timeliness.temporal_pairs_checked, 1);
    assert_eq!(timeliness.temporal_violations, 1);
}

/// An all-null Arrow batch still analyzes every row: the quality input keeps
/// one value per row, so the sample is not judged too small to score.
#[cfg(feature = "arrow")]
#[test]
fn arrow_all_null_batch_keeps_its_rows_as_the_quality_sample() {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof::{AnalysisOptions, DataFrameLibrary, DataSource, ExecutionMetadata};
    use dataprof_parquet::RecordBatchAnalyzer;
    use dataprof_runtime::ReportAssembler;

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
    let array: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>; 12]));
    let batch = RecordBatch::try_new(schema.clone(), vec![array]).unwrap();

    let options = AnalysisOptions::default();
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    analyzer.initialize_schema(schema.as_ref()).unwrap();
    analyzer.process_batch(&batch).unwrap();

    let mut aligned_data = std::collections::HashMap::new();
    let mut aligned_validity = std::collections::HashMap::new();
    aligned_data.insert("v".to_string(), vec![String::new(); batch.num_rows()]);
    aligned_validity.insert("v".to_string(), vec![false; batch.num_rows()]);

    let report = ReportAssembler::new(
        DataSource::DataFrame {
            name: "all_null".to_string(),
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
    .with_analysis_options(&options)
    .build();

    assert_eq!(report.column_profiles[0].null_count, 12);
    let quality = report.quality.as_ref().expect("quality");
    assert!(!quality.metrics.low_sample_warning);
}
