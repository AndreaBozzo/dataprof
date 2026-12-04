//! Top-level `StructArray` to `RecordBatch` conversion preserves parent null masks (#1474).
//!
//! `python/tests/test_struct_null_rows.py` is the Python twin covering the FFI
//! array, record batch, stream/chunked-array, and Polars routes.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, DictionaryArray, Int8Array, Int32Array, Int64Array, LargeStringArray,
    NullArray, PrimitiveRunBuilder, RecordBatch, StringArray, StructArray, UnionArray,
};
use arrow::array::{ArrayData, make_array};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::datatypes::{
    DataType as ArrowDataType, Field, Fields, Int8Type, Int32Type, Int64Type, Schema, UnionFields,
    UnionMode,
};
use dataprof::{ColumnProfile, ColumnStats, DataType};
use dataprof_parquet::{
    RecordBatchAnalyzer, apply_row_nulls, struct_array_into_parts, struct_array_to_record_batch,
};

fn profile_batch(batch: &RecordBatch) -> Vec<ColumnProfile> {
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer.process_batch(batch).unwrap();
    analyzer.to_profiles(false, false, None)
}

fn column<'a>(profiles: &'a [ColumnProfile], name: &str) -> &'a ColumnProfile {
    profiles
        .iter()
        .find(|profile| profile.name == name)
        .unwrap_or_else(|| panic!("missing column {name}"))
}

fn numeric_min(profile: &ColumnProfile) -> Option<f64> {
    match &profile.stats {
        ColumnStats::Numeric(stats) => Some(stats.min),
        _ => None,
    }
}

fn numeric_max(profile: &ColumnProfile) -> Option<f64> {
    match &profile.stats {
        ColumnStats::Numeric(stats) => Some(stats.max),
        _ => None,
    }
}

#[test]
fn null_parent_masks_non_null_child_values_and_matches_flat_batch() {
    // Child holds a non-null `0` at row 1 under a null parent row, and is
    // declared non-nullable on the struct field.
    let fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, false)]);
    let child: ArrayRef = Arc::new(Int64Array::from(vec![10, 0, 20]));
    let parent_nulls = NullBuffer::from(vec![true, false, true]);
    let struct_array = StructArray::new(fields, vec![child], Some(parent_nulls));

    let batch = struct_array_to_record_batch(&struct_array).unwrap();
    assert_eq!(batch.num_rows(), 3);
    assert!(batch.schema().field(0).is_nullable());
    assert_eq!(batch.column(0).null_count(), 1);
    assert!(batch.column(0).is_null(1));
    batch.column(0).to_data().validate_full().unwrap();

    let expected_schema = Arc::new(Schema::new(vec![Field::new(
        "amount",
        ArrowDataType::Int64,
        true,
    )]));
    let expected = RecordBatch::try_new(
        expected_schema,
        vec![Arc::new(Int64Array::from(vec![Some(10), None, Some(20)]))],
    )
    .unwrap();

    let actual_profiles = profile_batch(&batch);
    let expected_profiles = profile_batch(&expected);
    let actual_col = column(&actual_profiles, "amount");
    let expected_col = column(&expected_profiles, "amount");
    assert_eq!(actual_col.null_count, 1);
    assert_eq!(numeric_min(actual_col), Some(10.0));
    assert_eq!(format!("{actual_col:?}"), format!("{expected_col:?}"));
}

#[test]
fn child_null_under_null_parent_is_counted_once() {
    // Row 0: both valid (10)
    // Row 1: parent null, child null (double null -> counted once)
    // Row 2: parent null, child non-null 1 (masked to null)
    // Row 3: parent valid, child null (child null preserved)
    let fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, true)]);
    let child: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(1), None]));
    let parent_nulls = NullBuffer::from(vec![true, false, false, true]);
    let struct_array = StructArray::new(fields, vec![child], Some(parent_nulls));

    let batch = struct_array_to_record_batch(&struct_array).unwrap();
    let col = batch.column(0);
    col.to_data().validate_full().unwrap();
    assert_eq!(col.null_count(), 3);
    assert!(!col.is_null(0));
    assert!(col.is_null(1));
    assert!(col.is_null(2));
    assert!(col.is_null(3));

    let profiles = profile_batch(&batch);
    let amount = column(&profiles, "amount");
    assert_eq!(amount.null_count, 3);
    assert_eq!(numeric_min(amount), Some(10.0));
    assert_eq!(numeric_max(amount), Some(10.0));
}

#[test]
fn parent_without_nulls_is_unchanged() {
    let fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, false)]);
    let child: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30]));

    for nulls in [None, Some(NullBuffer::from(vec![true, true, true]))] {
        let struct_array = StructArray::new(fields.clone(), vec![Arc::clone(&child)], nulls);
        let batch = struct_array_to_record_batch(&struct_array).unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert!(!batch.schema().field(0).is_nullable());
        assert_eq!(batch.column(0).null_count(), 0);
        let profiles = profile_batch(&batch);
        let amount = column(&profiles, "amount");
        assert_eq!(amount.null_count, 0);
        assert_eq!(numeric_min(amount), Some(10.0));
        assert_eq!(numeric_max(amount), Some(30.0));
    }
}

#[test]
fn sliced_struct_and_offset_children_match_unsliced() {
    // Base arrays with distinct sentinel values at every slot so any off-by-one
    // error in either parent or child offset changes null_count or min/max.
    let base_amounts = Int64Array::from(vec![900, 1, 10, 2, 30, 3, 40]);
    let offset_amounts: ArrayRef = Arc::new(base_amounts.slice(1, 5)); // [1, 10, 2, 30, 3], offset=1

    let base_nullable = Int64Array::from(vec![
        Some(800),
        Some(700),
        Some(100),
        Some(5),
        Some(200),
        None,
        Some(300),
        Some(600),
    ]);
    let offset_nullable: ArrayRef = Arc::new(base_nullable.slice(2, 5)); // [100, 5, 200, None, 300], offset=2

    let base_labels = StringArray::from(vec![
        Some("z0"),
        Some("z1"),
        Some("a"),
        Some("hidden"),
        Some("b"),
        Some("z5"),
        Some("z6"),
    ]);
    let offset_labels: ArrayRef = Arc::new(base_labels.slice(1, 5)); // ["z1", "a", "hidden", "b", "z5"], offset=1

    // Parent length 5, nulls at indices 0 and 2: [false, true, false, true, true]
    let parent_nulls = NullBuffer::from(vec![false, true, false, true, true]);
    let fields = Fields::from(vec![
        Field::new("amount", ArrowDataType::Int64, true),
        Field::new("nullable_amount", ArrowDataType::Int64, true),
        Field::new("label", ArrowDataType::Utf8, true),
    ]);
    let full = StructArray::new(
        fields,
        vec![offset_amounts, offset_nullable, offset_labels],
        Some(parent_nulls),
    );

    // Slice(1, 3) selects indices 1, 2, 3 of `full`:
    //   parent valid: [true, false, true]
    //   amount:          [Some(10), None (hides 2), Some(30)]
    //   nullable_amount: [Some(5),  None (hides 200), None (child null)]
    //   label:           [Some("a"), None (hides "hidden"), Some("b")]
    let sliced = full.slice(1, 3);
    let batch = struct_array_to_record_batch(&sliced).unwrap();
    for col in batch.columns() {
        col.to_data().validate_full().unwrap();
    }

    let expected_schema = Arc::new(Schema::new(vec![
        Field::new("amount", ArrowDataType::Int64, true),
        Field::new("nullable_amount", ArrowDataType::Int64, true),
        Field::new("label", ArrowDataType::Utf8, true),
    ]));
    let expected = RecordBatch::try_new(
        expected_schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
            Arc::new(Int64Array::from(vec![Some(5), None, None])),
            Arc::new(StringArray::from(vec![Some("a"), None, Some("b")])),
        ],
    )
    .unwrap();

    let actual_profiles = profile_batch(&batch);
    let expected_profiles = profile_batch(&expected);
    assert_eq!(
        format!("{actual_profiles:?}"),
        format!("{expected_profiles:?}")
    );

    let amount = column(&actual_profiles, "amount");
    assert_eq!(amount.null_count, 1);
    assert_eq!(numeric_min(amount), Some(10.0));
    assert_eq!(numeric_max(amount), Some(30.0));

    let nullable_amount = column(&actual_profiles, "nullable_amount");
    assert_eq!(nullable_amount.null_count, 2);
    assert_eq!(numeric_min(nullable_amount), Some(5.0));

    let label = column(&actual_profiles, "label");
    assert_eq!(label.null_count, 1);
    assert_eq!(label.unique_count, Some(2));
}

#[test]
fn zero_row_and_zero_field_structs_preserve_shape_and_row_count() {
    // Zero-row struct with fields
    let fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, true)]);
    let empty_struct = StructArray::new_empty_fields(0, None);
    let empty_with_fields = StructArray::new(
        fields,
        vec![Arc::new(Int64Array::from(Vec::<Option<i64>>::new()))],
        None,
    );
    let batch = struct_array_to_record_batch(&empty_with_fields).unwrap();
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.num_columns(), 1);
    assert_eq!(batch.schema().field(0).name(), "amount");

    // Zero-field struct with 0 rows
    let zero_field_empty = struct_array_to_record_batch(&empty_struct).unwrap();
    assert_eq!(zero_field_empty.num_rows(), 0);
    assert_eq!(zero_field_empty.num_columns(), 0);

    // Zero-field struct with null rows preserves row count (#723)
    let all_null_zero_fields = StructArray::new_null(Fields::empty(), 3);
    let batch_all_null = struct_array_to_record_batch(&all_null_zero_fields).unwrap();
    assert_eq!(batch_all_null.num_rows(), 3);
    assert_eq!(batch_all_null.num_columns(), 0);

    let mixed_zero_fields =
        StructArray::new_empty_fields(3, Some(NullBuffer::from(vec![true, false, true])));
    let batch_mixed = struct_array_to_record_batch(&mixed_zero_fields).unwrap();
    assert_eq!(batch_mixed.num_rows(), 3);
    assert_eq!(batch_mixed.num_columns(), 0);
}

#[test]
fn dictionary_string_null_ree_and_nested_struct_children_are_masked() {
    // 4 rows; parent null at rows 1 and 3: [true, false, true, false]
    let parent_nulls = NullBuffer::from(vec![true, false, true, false]);

    let utf8: ArrayRef = Arc::new(StringArray::from(vec![
        Some("keep"),
        Some("hidden"),
        Some("also_keep"),
        None,
    ]));
    let large_utf8: ArrayRef = Arc::new(LargeStringArray::from(vec![
        Some("L1"),
        Some("L_hidden"),
        None,
        Some("L_hidden2"),
    ]));

    // Dictionary<Int8, Utf8>: keys [0, 1, 0, None] over ["alpha", "beta"]
    // Row 1 has valid key 1 ("beta") under a null parent -> must become null.
    // Row 3 has null key under a null parent -> counted once.
    let dict_keys = Int8Array::from(vec![Some(0), Some(1), Some(0), None]);
    let dict_values: ArrayRef = Arc::new(StringArray::from(vec!["alpha", "beta"]));
    let dict: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(dict_keys, dict_values));

    // NullArray child: must remain a valid NullArray with no null bitmap attached.
    let null_col: ArrayRef = Arc::new(NullArray::new(4));

    // RunEndEncoded<Int32, Int64>: values [10, 10, 20, 20] -> after parent mask [10, None, 20, None]
    let mut ree_builder = PrimitiveRunBuilder::<Int32Type, Int64Type>::new();
    for value in [10i64, 10, 20, 20] {
        ree_builder.append_value(value);
    }
    let ree: ArrayRef = Arc::new(ree_builder.finish());

    // Nested struct child: inner has valid row 1 (hidden by outer null) and null row 2 (inner null).
    let inner_fields = Fields::from(vec![Field::new("x", ArrowDataType::Int64, false)]);
    let inner: ArrayRef = Arc::new(StructArray::new(
        inner_fields.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 999, 0, 888]))],
        Some(NullBuffer::from(vec![true, true, false, true])),
    ));

    let fields = Fields::from(vec![
        Field::new("text", ArrowDataType::Utf8, true),
        Field::new("large_text", ArrowDataType::LargeUtf8, true),
        Field::new("dict", dict.data_type().clone(), true),
        Field::new("always_null", ArrowDataType::Null, true),
        Field::new("ree", ree.data_type().clone(), false),
        Field::new("nested", ArrowDataType::Struct(inner_fields), true),
    ]);
    let struct_array = StructArray::new(
        fields,
        vec![utf8, large_utf8, dict, null_col, ree, inner],
        Some(parent_nulls),
    );

    let batch = struct_array_to_record_batch(&struct_array).unwrap();
    for col in batch.columns() {
        col.to_data().validate_full().unwrap();
    }

    let profiles = profile_batch(&batch);

    let text_col = column(&profiles, "text");
    assert_eq!(text_col.null_count, 2);
    assert_eq!(text_col.unique_count, Some(2));

    let large_text_col = column(&profiles, "large_text");
    assert_eq!(large_text_col.null_count, 3);
    assert_eq!(large_text_col.unique_count, Some(1));

    let dict_col = column(&profiles, "dict");
    assert_eq!(dict_col.null_count, 2);
    assert_eq!(dict_col.unique_count, Some(1));

    let null_profile = column(&profiles, "always_null");
    assert_eq!(null_profile.null_count, 4);

    let ree_profile = column(&profiles, "ree");
    assert_eq!(ree_profile.null_count, 2);
    assert_eq!(numeric_min(ree_profile), Some(10.0));
    assert_eq!(numeric_max(ree_profile), Some(20.0));

    // Nested struct is profiled as DataType::Nested with parent-masked null count:
    // row 0 valid, row 1 outer-null, row 2 inner-null, row 3 outer-null -> 3 nulls.
    let nested_profile = column(&profiles, "nested");
    assert_eq!(nested_profile.data_type, DataType::Nested);
    assert_eq!(nested_profile.total_count, 4);
    assert_eq!(nested_profile.null_count, 3);
}

#[test]
fn union_child_under_null_parent_returns_error_instead_of_leaking_values() {
    let union_fields: UnionFields = [(0i8, Arc::new(Field::new("a", ArrowDataType::Int32, true)))]
        .into_iter()
        .collect();
    let union_array = UnionArray::try_new(
        union_fields.clone(),
        ScalarBuffer::from(vec![0i8, 0i8]),
        None,
        vec![Arc::new(Int32Array::from(vec![10, 20])) as ArrayRef],
    )
    .unwrap();
    let fields = Fields::from(vec![Field::new(
        "u",
        ArrowDataType::Union(union_fields, UnionMode::Sparse),
        true,
    )]);
    let struct_array = StructArray::new(
        fields,
        vec![Arc::new(union_array) as ArrayRef],
        Some(NullBuffer::from(vec![true, false])),
    );

    let err = struct_array_to_record_batch(&struct_array).unwrap_err();
    assert!(
        err.to_string().contains("Union"),
        "expected error mentioning Union, got: {err}"
    );
}

fn union_and_amount_struct() -> StructArray {
    let union_fields: UnionFields = [(0i8, Arc::new(Field::new("a", ArrowDataType::Int32, true)))]
        .into_iter()
        .collect();
    let union_array = UnionArray::try_new(
        union_fields.clone(),
        ScalarBuffer::from(vec![0i8, 0i8, 0i8]),
        None,
        vec![Arc::new(Int32Array::from(vec![10, 20, 30])) as ArrayRef],
    )
    .unwrap();
    let fields = Fields::from(vec![
        Field::new("amount", ArrowDataType::Int64, true),
        Field::new(
            "u",
            ArrowDataType::Union(union_fields, UnionMode::Sparse),
            true,
        ),
    ]);
    StructArray::new(
        fields,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            Arc::new(union_array) as ArrayRef,
        ],
        Some(NullBuffer::from(vec![true, false, true])),
    )
}

#[test]
fn a_union_column_the_selection_or_row_limit_drops_is_never_masked() {
    let (batch, row_nulls) = struct_array_into_parts(&union_and_amount_struct()).unwrap();
    let row_nulls = row_nulls.expect("the struct has a null row");

    let projected = batch.project(&[0]).unwrap();
    let masked = apply_row_nulls(&projected, &row_nulls).unwrap();
    assert_eq!(masked.column(0).null_count(), 1);

    let first_row = batch.slice(0, 1);
    let masked = apply_row_nulls(&first_row, &row_nulls.slice(0, 1)).unwrap();
    assert_eq!(masked.num_rows(), 1);

    assert!(apply_row_nulls(&batch, &row_nulls).is_err());
}

#[test]
#[allow(unsafe_code)]
fn a_malformed_run_end_encoded_child_is_an_error_not_a_panic() {
    let ree_type = ArrowDataType::RunEndEncoded(
        Arc::new(Field::new("run_ends", ArrowDataType::Int32, false)),
        Arc::new(Field::new("values", ArrowDataType::Int64, true)),
    );
    // Three logical rows, but the last run ends at 1.
    // SAFETY: deliberately invalid, as unchecked FFI data can be; the helper
    // must reject it before decoding.
    let data = unsafe {
        ArrayData::builder(ree_type.clone())
            .len(3)
            .add_child_data(Int32Array::from(vec![1]).to_data())
            .add_child_data(Int64Array::from(vec![10]).to_data())
            .build_unchecked()
    };
    let struct_array = StructArray::new(
        Fields::from(vec![Field::new("r", ree_type, true)]),
        vec![make_array(data)],
        Some(NullBuffer::from(vec![true, false, true])),
    );
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        struct_array_to_record_batch(&struct_array)
    }));
    assert!(
        matches!(result, Ok(Err(_))),
        "expected an error, got a panic or a batch"
    );
}
