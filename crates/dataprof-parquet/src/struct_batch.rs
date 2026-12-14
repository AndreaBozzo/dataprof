use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, StructArray, make_array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchOptions;
use dataprof_core::DataProfilerError;

/// Return a copy of `field` with `nullable = true` on itself and on nested
/// child fields that may hold nulls, preserving the logical type, field
/// metadata (including Arrow extension metadata), and dictionary ordering.
///
/// Arrow C++ and PyArrow treat `nullable` as schema metadata rather than a
/// physical invariant, so a valid table or stream can carry nulls in a column
/// declared `not null` (for example after `RecordBatch.from_struct_array` on a
/// struct with a null row). Relaxing nullability on the type passed to FFI
/// import lets arrow-rs validate buffer bounds, offsets, UTF-8, dictionary
/// keys, and run ends without refusing those nulls, while callers keep the
/// original declared schema for reporting (#1483).
pub fn relax_field_nullability(field: &Field) -> Field {
    let relaxed_type = relax_data_type_nullability(field.data_type());
    let mut updated = field.clone();
    if updated.data_type() != &relaxed_type {
        updated = updated.with_data_type(relaxed_type);
    }
    if !updated.is_nullable() {
        updated = updated.with_nullable(true);
    }
    updated
}

/// Return a copy of `data_type` with `nullable = true` on every child field
/// that may legally hold nulls in Arrow, keeping `RunEndEncoded`'s structural
/// `run_ends` child non-nullable (#1483).
pub fn relax_data_type_nullability(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(item) => DataType::List(Arc::new(relax_field_nullability(item))),
        DataType::LargeList(item) => DataType::LargeList(Arc::new(relax_field_nullability(item))),
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(Arc::new(relax_field_nullability(item)), *size)
        }
        DataType::ListView(item) => DataType::ListView(Arc::new(relax_field_nullability(item))),
        DataType::LargeListView(item) => {
            DataType::LargeListView(Arc::new(relax_field_nullability(item)))
        }
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| Arc::new(relax_field_nullability(field)))
                .collect(),
        ),
        DataType::Map(entries, keys_sorted) => {
            // Arrow's Map layout requires the `entries` struct field to be
            // non-nullable, and its `key` field is structurally non-nullable in
            // arrow-rs's validator; relax the `value` child (and any nested
            // descendants) so nulls in non-nullable map values stay profilable.
            let relaxed_entries = match entries.data_type() {
                DataType::Struct(pair) if pair.len() == 2 => {
                    let key_type = relax_data_type_nullability(pair[0].data_type());
                    let mut key = pair[0].as_ref().clone();
                    if key.data_type() != &key_type {
                        key = key.with_data_type(key_type);
                    }
                    let value = relax_field_nullability(&pair[1]);
                    entries.as_ref().clone().with_data_type(DataType::Struct(
                        vec![Arc::new(key), Arc::new(value)].into(),
                    ))
                }
                _ => relax_field_nullability(entries),
            };
            DataType::Map(Arc::new(relaxed_entries), *keys_sorted)
        }
        DataType::Union(fields, mode) => DataType::Union(
            fields
                .iter()
                .map(|(type_id, field)| (type_id, Arc::new(relax_field_nullability(field))))
                .collect(),
            *mode,
        ),
        DataType::Dictionary(key_type, value_type) => DataType::Dictionary(
            key_type.clone(),
            Box::new(relax_data_type_nullability(value_type)),
        ),
        // Run ends are structural indices and must stay non-nullable per the
        // Arrow spec; only the logical values child can hold nulls.
        DataType::RunEndEncoded(run_ends, values) => DataType::RunEndEncoded(
            Arc::clone(run_ends),
            Arc::new(relax_field_nullability(values)),
        ),
        _ => data_type.clone(),
    }
}

/// Convert a top-level [`StructArray`] into a [`RecordBatch`], propagating any
/// struct-level null mask into every child column.
///
/// In Arrow, a null row of a `StructArray` leaves its child arrays' underlying
/// slots unspecified (often zeroed or holding stale values). Taking
/// `struct_array.columns()` directly drops the parent mask, turning null struct
/// rows into valid child values. This helper unions each child's validity with
/// the parent's (valid iff both parent and child are valid), marks non-nullable
/// fields nullable when nulls are present, and preserves the struct's
/// row count even when it has zero fields (#723, #1474, #1483).
pub fn struct_array_to_record_batch(
    struct_array: &StructArray,
) -> Result<RecordBatch, DataProfilerError> {
    let (batch, row_nulls) = struct_array_into_parts(struct_array)?;
    match row_nulls {
        Some(row_nulls) => apply_row_nulls(&batch, &row_nulls),
        None => Ok(batch),
    }
}

/// Split a top-level [`StructArray`] into a [`RecordBatch`] of its children as
/// they are, and the struct's null mask when it has a null row.
///
/// The batch is not yet safe to analyze when a mask is returned: pass both to
/// [`apply_row_nulls`] after slicing and projecting the batch, so the mask is
/// applied only to the rows and columns that will be read. That keeps a row
/// limit bounded, and leaves a column that cannot take the mask (a union)
/// harmless unless it is selected (#1474).
///
/// If a child column declared `nullable = false` already holds nulls (valid in
/// Arrow C++ / PyArrow), its field is marked nullable in the returned batch so
/// `RecordBatch::try_new_with_options` accepts it without copying the column
/// (#1483). Fields without nulls keep their declared nullability.
pub fn struct_array_into_parts(
    struct_array: &StructArray,
) -> Result<(RecordBatch, Option<NullBuffer>), DataProfilerError> {
    let options = RecordBatchOptions::new().with_row_count(Some(struct_array.len()));
    let schema = Arc::new(Schema::new(
        struct_array
            .fields()
            .iter()
            .zip(struct_array.columns())
            .map(|(field, column)| {
                if !field.is_nullable() && column_may_contain_nulls(column) {
                    field.as_ref().clone().with_nullable(true)
                } else {
                    field.as_ref().clone()
                }
            })
            .collect::<Vec<_>>(),
    ));
    let batch =
        RecordBatch::try_new_with_options(schema, struct_array.columns().to_vec(), &options)?;
    let row_nulls = struct_array
        .nulls()
        .filter(|nulls| nulls.null_count() > 0)
        .cloned();
    Ok((batch, row_nulls))
}

/// O(1), panic-free check for whether `column` can carry logical nulls even on
/// unvalidated FFI data (avoiding dictionary key or run-end indexing).
fn column_may_contain_nulls(column: &ArrayRef) -> bool {
    if column.null_count() > 0 {
        return true;
    }
    match column.data_type() {
        DataType::Dictionary(_, _) => column
            .to_data()
            .child_data()
            .first()
            .is_some_and(|values| values.null_count() > 0),
        DataType::RunEndEncoded(_, _) => column
            .to_data()
            .child_data()
            .get(1)
            .is_some_and(|values| values.null_count() > 0),
        DataType::Union(_, _) => column
            .to_data()
            .child_data()
            .iter()
            .any(|child| child.null_count() > 0),
        _ => false,
    }
}

/// Make every column of `batch` null where `row_nulls` is null, marking the
/// affected fields nullable. `row_nulls` must have one entry per row of `batch`.
///
/// A run-end encoded column is validated and decoded to apply the mask; other
/// columns are rebuilt with their validity checked by the Arrow builder.
pub fn apply_row_nulls(
    batch: &RecordBatch,
    row_nulls: &NullBuffer,
) -> Result<RecordBatch, DataProfilerError> {
    if row_nulls.len() != batch.num_rows() {
        return Err(ArrowError::InvalidArgumentError(format!(
            "a row mask of {} rows cannot apply to a batch of {} rows",
            row_nulls.len(),
            batch.num_rows()
        ))
        .into());
    }
    if row_nulls.null_count() == 0 {
        return Ok(batch.clone());
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let schema = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());

    for (field, child) in schema.fields().iter().zip(batch.columns()) {
        let masked = apply_parent_nulls(child, row_nulls)?;
        fields.push(masked_field(field, masked.data_type()));
        columns.push(masked);
    }

    let schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

fn masked_field(field: &Field, data_type: &DataType) -> Field {
    let mut updated = field.clone();
    if updated.data_type() != data_type {
        updated = updated.with_data_type(data_type.clone());
    }
    if !updated.is_nullable() {
        updated = updated.with_nullable(true);
    }
    updated
}

fn apply_parent_nulls(
    child: &ArrayRef,
    parent_nulls: &NullBuffer,
) -> Result<ArrayRef, DataProfilerError> {
    match child.data_type() {
        // Every slot of a NullArray is already logically null, and the Arrow
        // columnar spec forbids attaching a validity bitmap to Null arrays.
        DataType::Null => Ok(Arc::clone(child)),
        // RunEndEncoded arrays cannot hold a top-level validity bitmap: decode,
        // apply the parent mask to the logical values, and re-encode with
        // nullable values.
        DataType::RunEndEncoded(run_ends_field, values_field) => {
            // The decoder indexes run ends without checking them, and imported
            // data is unchecked: validate first so bad input is an error, not
            // a panic.
            child.to_data().validate_full()?;
            let decoded = arrow::compute::cast(child.as_ref(), values_field.data_type())?;
            let masked = apply_parent_nulls(&decoded, parent_nulls)?;
            let target_values = if values_field.is_nullable() {
                Arc::clone(values_field)
            } else {
                Arc::new(values_field.as_ref().clone().with_nullable(true))
            };
            let target_type = DataType::RunEndEncoded(Arc::clone(run_ends_field), target_values);
            Ok(arrow::compute::cast(masked.as_ref(), &target_type)?)
        }
        // Union arrays have no top-level validity bitmap in Arrow; their
        // nullness lives inside whichever variant child each row selects.
        DataType::Union(_, _) => Err(ArrowError::InvalidArgumentError(
            "cannot apply parent struct null mask to a Union child column".to_string(),
        )
        .into()),
        _ => {
            let merged = NullBuffer::union(child.nulls(), Some(parent_nulls));
            let data = child.to_data().into_builder().nulls(merged).build()?;
            Ok(make_array(data))
        }
    }
}
