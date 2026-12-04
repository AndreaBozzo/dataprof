//! Arrow columns declared `not null` that hold nulls profile and count their nulls (#1483).
//!
//! `python/tests/test_declared_not_null.py` is the Python twin covering the
//! PyArrow Table, RecordBatch, `RecordBatch.from_struct_array`, StructArray,
//! `RecordBatchReader`, custom `__arrow_c_array__` / `__arrow_c_stream__`,
//! `interop.profile_arrow`, `interop.profile_dataframe`, Parquet, and Polars routes.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayData, ArrayRef, Decimal128Array, DictionaryArray, Int8Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StructArray, make_array,
};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType as ArrowDataType, Field, Fields, Int8Type, Schema};
use arrow::ffi::{from_ffi_and_data_type, to_ffi};
use dataprof::{ColumnProfile, ColumnStats, DataType, NativeType};
use dataprof_parquet::{
    RecordBatchAnalyzer, relax_data_type_nullability, relax_field_nullability,
    struct_array_into_parts, struct_array_to_record_batch,
};

fn profile_with_declared_schema(batch: &RecordBatch, declared: &Schema) -> Vec<ColumnProfile> {
    let mut analyzer = RecordBatchAnalyzer::new();
    analyzer.initialize_schema(batch.schema().as_ref()).unwrap();
    for field in declared.fields() {
        analyzer.set_native_type(
            field.name(),
            Some(NativeType::new(
                NativeType::ARROW,
                dataprof_parquet::arrow_type_name(field),
            )),
        );
    }
    analyzer.process_batch(batch).unwrap();
    analyzer.to_profiles(false, false, None)
}

#[allow(unsafe_code)]
fn unchecked_struct_array(
    fields: Fields,
    children: Vec<ArrayRef>,
    len: usize,
    parent_nulls: Option<NullBuffer>,
) -> StructArray {
    // SAFETY: Mirrors Arrow C++ / PyArrow importing a struct whose child field
    // is declared `nullable = false` while the child array carries nulls. All
    // buffer lengths and types match `len`.
    let mut builder = ArrayData::builder(ArrowDataType::Struct(fields)).len(len);
    if let Some(nulls) = parent_nulls {
        builder = builder.nulls(Some(nulls));
    }
    for child in children {
        builder = builder.add_child_data(child.to_data());
    }
    StructArray::from(unsafe { builder.build_unchecked() })
}

#[allow(unsafe_code)]
fn round_trip_ffi_relaxed(struct_array: &StructArray) -> (Schema, RecordBatch, Option<NullBuffer>) {
    let declared_fields = struct_array.fields().clone();
    let declared_schema = Schema::new(declared_fields.clone());
    let (ffi_array, _ffi_schema) = to_ffi(&struct_array.to_data()).unwrap();
    let relaxed = relax_data_type_nullability(&ArrowDataType::Struct(declared_fields));
    // SAFETY: `ffi_array` was just produced by `to_ffi` for the same buffers,
    // and `relaxed` changes only field nullability flags.
    let imported = unsafe { from_ffi_and_data_type(ffi_array, relaxed) }.unwrap();
    imported.validate().unwrap();
    imported.validate_full().unwrap();
    let imported_struct = StructArray::from(imported);
    let (batch, row_nulls) = struct_array_into_parts(&imported_struct).unwrap();
    (declared_schema, batch, row_nulls)
}

#[test]
fn non_nullable_columns_holding_nulls_profile_across_struct_and_ffi_routes() {
    let mut wrong: Vec<String> = Vec::new();

    // 1. Flat int64 declared not null holding [10, None]
    let int_fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, false)]);
    let int_child: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None]));
    let int_struct = unchecked_struct_array(int_fields.clone(), vec![int_child], 2, None);

    // Direct Rust `struct_array_to_record_batch`
    match struct_array_to_record_batch(&int_struct) {
        Ok(batch) => {
            let profiles = profile_with_declared_schema(&batch, &Schema::new(int_fields.clone()));
            let col = &profiles[0];
            if col.total_count != 2 || col.null_count != 1 {
                wrong.push(format!(
                    "direct/int64: expected rows=2 nulls=1, got rows={} nulls={}",
                    col.total_count, col.null_count
                ));
            }
            if col.data_type != DataType::Integer {
                wrong.push(format!(
                    "direct/int64: expected Integer, got {:?}",
                    col.data_type
                ));
            }
            if col.native_type != Some(NativeType::new(NativeType::ARROW, "int64")) {
                wrong.push(format!(
                    "direct/int64: expected arrow:int64, got {:?}",
                    col.native_type
                ));
            }
        }
        Err(err) => wrong.push(format!("direct/int64: refused: {err}")),
    }

    // FFI import with relaxed validation (mirrors Python array & stream routes)
    let (declared, batch, row_nulls) = round_trip_ffi_relaxed(&int_struct);
    if row_nulls.is_some() {
        wrong.push("ffi/int64: unexpected parent row_nulls".to_string());
    }
    let profiles = profile_with_declared_schema(&batch, &declared);
    let col = &profiles[0];
    if col.total_count != 2
        || col.null_count != 1
        || col.data_type != DataType::Integer
        || col.native_type != Some(NativeType::new(NativeType::ARROW, "int64"))
    {
        wrong.push(format!("ffi/int64: unexpected profile {col:?}"));
    }

    // 2. Decimal128(12, 2) declared not null holding [12.34, None]
    let dec_type = ArrowDataType::Decimal128(12, 2);
    let dec_fields = Fields::from(vec![Field::new("price", dec_type.clone(), false)]);
    let dec_child: ArrayRef = Arc::new(
        Decimal128Array::from(vec![Some(1234), None])
            .with_precision_and_scale(12, 2)
            .unwrap(),
    );
    let dec_struct = unchecked_struct_array(dec_fields.clone(), vec![dec_child], 2, None);
    match struct_array_to_record_batch(&dec_struct) {
        Ok(batch) => {
            let profiles = profile_with_declared_schema(&batch, &Schema::new(dec_fields));
            let col = &profiles[0];
            if col.total_count != 2
                || col.null_count != 1
                || col.data_type != DataType::Float
                || col.native_type != Some(NativeType::new(NativeType::ARROW, "decimal128(12, 2)"))
            {
                wrong.push(format!("direct/decimal128: unexpected profile {col:?}"));
            }
        }
        Err(err) => wrong.push(format!("direct/decimal128: refused: {err}")),
    }

    // 3. Dictionary<Int8, Utf8> declared not null with valid keys pointing to a null value
    let dict_keys = Int8Array::from(vec![0, 1]);
    let dict_values: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None]));
    let dict_array: ArrayRef = Arc::new(DictionaryArray::<Int8Type>::new(dict_keys, dict_values));
    let dict_fields = Fields::from(vec![Field::new(
        "status",
        dict_array.data_type().clone(),
        false,
    )]);
    let dict_struct = unchecked_struct_array(dict_fields.clone(), vec![dict_array], 2, None);
    match struct_array_to_record_batch(&dict_struct) {
        Ok(batch) => {
            let profiles = profile_with_declared_schema(&batch, &Schema::new(dict_fields));
            let col = &profiles[0];
            if col.total_count != 2
                || col.null_count != 1
                || col.data_type != DataType::String
                || col.native_type
                    != Some(NativeType::new(
                        NativeType::ARROW,
                        "dictionary<values=string, indices=int8, ordered=0>",
                    ))
            {
                wrong.push(format!("direct/dictionary: unexpected profile {col:?}"));
            }
        }
        Err(err) => wrong.push(format!("direct/dictionary: refused: {err}")),
    }

    // 4. Parent struct null combined with child null on a non-nullable field
    // Row 0: valid (10); Row 1: parent null hiding 0; Row 2: child null -> 2 nulls, min/max 10.
    let combined_child: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), Some(0), None]));
    let combined_struct = unchecked_struct_array(
        int_fields.clone(),
        vec![combined_child],
        3,
        Some(NullBuffer::from(vec![true, false, true])),
    );
    match struct_array_to_record_batch(&combined_struct) {
        Ok(batch) => {
            let profiles = profile_with_declared_schema(&batch, &Schema::new(int_fields));
            let col = &profiles[0];
            let min = match &col.stats {
                ColumnStats::Numeric(stats) => Some(stats.min),
                _ => None,
            };
            if col.total_count != 3 || col.null_count != 2 || min != Some(10.0) {
                wrong.push(format!(
                    "direct/combined: expected rows=3 nulls=2 min=10, got rows={} nulls={} min={:?}",
                    col.total_count, col.null_count, min
                ));
            }
        }
        Err(err) => wrong.push(format!("direct/combined: refused: {err}")),
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
#[allow(unsafe_code)]
fn nested_non_nullable_children_validate_via_relax_and_keep_declared_native_type() {
    let mut wrong: Vec<String> = Vec::new();

    // 1. Nested struct<amount: int64 not null> with a null child
    let inner_fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, false)]);
    let inner_struct = unchecked_struct_array(
        inner_fields.clone(),
        vec![Arc::new(Int64Array::from(vec![Some(10), None]))],
        2,
        None,
    );
    let outer_struct_fields = Fields::from(vec![Field::new(
        "s",
        ArrowDataType::Struct(inner_fields),
        false,
    )]);
    let outer_struct = unchecked_struct_array(
        outer_struct_fields,
        vec![Arc::new(inner_struct) as ArrayRef],
        2,
        None,
    );
    let (declared, batch, _) = round_trip_ffi_relaxed(&outer_struct);
    let profiles = profile_with_declared_schema(&batch, &declared);
    let col = &profiles[0];
    if col.total_count != 2
        || col.null_count != 0
        || col.data_type != DataType::Nested
        || col.native_type
            != Some(NativeType::new(
                NativeType::ARROW,
                "struct<amount: int64 not null>",
            ))
    {
        wrong.push(format!("nested_struct: unexpected profile {col:?}"));
    }

    // 2. List<item: int64 not null> with a null element
    let item_field = Arc::new(Field::new("item", ArrowDataType::Int64, false));
    let list_type = ArrowDataType::List(item_field);
    let list_data = unsafe {
        ArrayData::builder(list_type.clone())
            .len(2)
            .add_buffer(
                OffsetBuffer::<i32>::from_lengths([1, 1])
                    .into_inner()
                    .into_inner(),
            )
            .add_child_data(Int64Array::from(vec![Some(10), None]).to_data())
            .build_unchecked()
    };
    let list_struct = unchecked_struct_array(
        Fields::from(vec![Field::new("xs", list_type, false)]),
        vec![make_array(list_data)],
        2,
        None,
    );
    let (declared, batch, _) = round_trip_ffi_relaxed(&list_struct);
    let profiles = profile_with_declared_schema(&batch, &declared);
    let col = &profiles[0];
    if col.total_count != 2
        || col.null_count != 0
        || col.data_type != DataType::Nested
        || col.native_type
            != Some(NativeType::new(
                NativeType::ARROW,
                "list<item: int64 not null>",
            ))
    {
        wrong.push(format!("nested_list: unexpected profile {col:?}"));
    }

    // 3. Map<string, int64 not null> with a null value
    let entries_fields = Fields::from(vec![
        Field::new("key", ArrowDataType::Utf8, false),
        Field::new("value", ArrowDataType::Int64, false),
    ]);
    let entries_struct = unchecked_struct_array(
        entries_fields.clone(),
        vec![
            Arc::new(StringArray::from(vec!["k1", "k2"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
        ],
        2,
        None,
    );
    let map_type = ArrowDataType::Map(
        Arc::new(Field::new(
            "entries",
            ArrowDataType::Struct(entries_fields),
            false,
        )),
        false,
    );
    let map_data = unsafe {
        ArrayData::builder(map_type.clone())
            .len(2)
            .add_buffer(
                OffsetBuffer::<i32>::from_lengths([1, 1])
                    .into_inner()
                    .into_inner(),
            )
            .add_child_data(entries_struct.to_data())
            .build_unchecked()
    };
    let map_struct = unchecked_struct_array(
        Fields::from(vec![Field::new("m", map_type, false)]),
        vec![make_array(map_data)],
        2,
        None,
    );
    let (declared, batch, _) = round_trip_ffi_relaxed(&map_struct);
    let profiles = profile_with_declared_schema(&batch, &declared);
    let col = &profiles[0];
    if col.total_count != 2
        || col.null_count != 0
        || col.data_type != DataType::Nested
        || col.native_type != Some(NativeType::new(NativeType::ARROW, "map<string, int64>"))
    {
        wrong.push(format!("nested_map: unexpected profile {col:?}"));
    }

    // 4. RunEndEncoded<run_ends: int32, values: int64 not null> with a null value
    let ree_type = ArrowDataType::RunEndEncoded(
        Arc::new(Field::new("run_ends", ArrowDataType::Int32, false)),
        Arc::new(Field::new("values", ArrowDataType::Int64, false)),
    );
    let ree_data = unsafe {
        ArrayData::builder(ree_type.clone())
            .len(2)
            .add_child_data(Int32Array::from(vec![1, 2]).to_data())
            .add_child_data(Int64Array::from(vec![Some(10), None]).to_data())
            .build_unchecked()
    };
    let ree_struct = unchecked_struct_array(
        Fields::from(vec![Field::new("r", ree_type, false)]),
        vec![make_array(ree_data)],
        2,
        None,
    );
    let (declared, batch, _) = round_trip_ffi_relaxed(&ree_struct);
    let profiles = profile_with_declared_schema(&batch, &declared);
    let col = &profiles[0];
    if col.total_count != 2
        || col.null_count != 1
        || col.data_type != DataType::Integer
        || col.native_type
            != Some(NativeType::new(
                NativeType::ARROW,
                "run_end_encoded<run_ends: int32, values: int64>",
            ))
    {
        wrong.push(format!("ree: unexpected profile {col:?}"));
    }

    // 5. relax_field_nullability preserves extension metadata and dictionary ordering
    let mut metadata = HashMap::new();
    metadata.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
    let ext_field =
        Field::new("id", ArrowDataType::FixedSizeBinary(16), false).with_metadata(metadata);
    let relaxed_ext = relax_field_nullability(&ext_field);
    if !relaxed_ext.is_nullable()
        || relaxed_ext
            .metadata()
            .get("ARROW:extension:name")
            .map(String::as_str)
            != Some("arrow.uuid")
    {
        wrong.push(format!(
            "extension_metadata: lost on relax: {relaxed_ext:?}"
        ));
    }

    // 6. Genuine Arrow spec violations are still rejected after relaxing nullability
    let bad_dict_type =
        ArrowDataType::Dictionary(Box::new(ArrowDataType::Int8), Box::new(ArrowDataType::Utf8));
    let bad_dict_data = unsafe {
        ArrayData::builder(bad_dict_type.clone())
            .len(1)
            .add_buffer(ScalarBuffer::from(vec![99i8]).into_inner())
            .add_child_data(StringArray::from(vec!["a", "b"]).to_data())
            .build_unchecked()
    };
    let bad_struct = unchecked_struct_array(
        Fields::from(vec![Field::new("bad", bad_dict_type, false)]),
        vec![make_array(bad_dict_data)],
        1,
        None,
    );
    let (ffi_array, _ffi_schema) = to_ffi(&bad_struct.to_data()).unwrap();
    let relaxed_bad = relax_data_type_nullability(bad_struct.data_type());
    let imported_bad = unsafe { from_ffi_and_data_type(ffi_array, relaxed_bad) }.unwrap();
    if imported_bad.validate_full().is_ok() {
        wrong
            .push("spec_violation: out-of-range dictionary key unexpectedly validated".to_string());
    }

    assert!(wrong.is_empty(), "failures:\n{}", wrong.join("\n"));
}

#[test]
fn non_nullable_child_without_nulls_keeps_declared_nullability() {
    let fields = Fields::from(vec![Field::new("amount", ArrowDataType::Int64, false)]);
    let child: ArrayRef = Arc::new(Int64Array::from(vec![10, 20]));
    let struct_array = StructArray::new(fields, vec![child], None);

    let (batch, row_nulls) = struct_array_into_parts(&struct_array).unwrap();
    assert!(row_nulls.is_none());
    assert!(!batch.schema().field(0).is_nullable());
    assert_eq!(batch.column(0).null_count(), 0);
}
