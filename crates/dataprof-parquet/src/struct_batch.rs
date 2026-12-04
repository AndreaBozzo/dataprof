use std::sync::Arc;

use arrow::array::{Array, ArrayRef, RecordBatch, StructArray, make_array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchOptions;

/// Convert a top-level [`StructArray`] into a [`RecordBatch`], propagating any
/// struct-level null mask into every child column.
///
/// In Arrow, a null row of a `StructArray` leaves its child arrays' underlying
/// slots unspecified (often zeroed or holding stale values). Taking
/// `struct_array.columns()` directly drops the parent mask, turning null struct
/// rows into valid child values. This helper unions each child's validity with
/// the parent's (valid iff both parent and child are valid), marks non-nullable
/// fields nullable when parent nulls are present, and preserves the struct's
/// row count even when it has zero fields (#723, #1474).
pub fn struct_array_to_record_batch(struct_array: &StructArray) -> Result<RecordBatch, ArrowError> {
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
pub fn struct_array_into_parts(
    struct_array: &StructArray,
) -> Result<(RecordBatch, Option<NullBuffer>), ArrowError> {
    let options = RecordBatchOptions::new().with_row_count(Some(struct_array.len()));
    let schema = Arc::new(Schema::new(
        struct_array
            .fields()
            .iter()
            .map(|field| field.as_ref().clone())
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

/// Make every column of `batch` null where `row_nulls` is null, marking the
/// affected fields nullable. `row_nulls` must have one entry per row of `batch`.
///
/// A run-end encoded column is validated and decoded to apply the mask; other
/// columns are rebuilt with their validity checked by the Arrow builder.
pub fn apply_row_nulls(
    batch: &RecordBatch,
    row_nulls: &NullBuffer,
) -> Result<RecordBatch, ArrowError> {
    if row_nulls.len() != batch.num_rows() {
        return Err(ArrowError::InvalidArgumentError(format!(
            "a row mask of {} rows cannot apply to a batch of {} rows",
            row_nulls.len(),
            batch.num_rows()
        )));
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
    RecordBatch::try_new_with_options(schema, columns, &options)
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

fn apply_parent_nulls(child: &ArrayRef, parent_nulls: &NullBuffer) -> Result<ArrayRef, ArrowError> {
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
            arrow::compute::cast(masked.as_ref(), &target_type)
        }
        // Union arrays have no top-level validity bitmap in Arrow; their
        // nullness lives inside whichever variant child each row selects.
        DataType::Union(_, _) => Err(ArrowError::InvalidArgumentError(
            "cannot apply parent struct null mask to a Union child column".to_string(),
        )),
        _ => {
            let merged = NullBuffer::union(child.nulls(), Some(parent_nulls));
            let data = child.to_data().into_builder().nulls(merged).build()?;
            Ok(make_array(data))
        }
    }
}
