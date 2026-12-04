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
    let options = RecordBatchOptions::new().with_row_count(Some(struct_array.len()));

    let Some(parent_nulls) = struct_array.nulls().filter(|nulls| nulls.null_count() > 0) else {
        let schema = Arc::new(Schema::new(
            struct_array
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>(),
        ));
        return RecordBatch::try_new_with_options(
            schema,
            struct_array.columns().to_vec(),
            &options,
        );
    };

    let mut fields = Vec::with_capacity(struct_array.num_columns());
    let mut columns = Vec::with_capacity(struct_array.num_columns());

    for (field, child) in struct_array.fields().iter().zip(struct_array.columns()) {
        let masked = apply_parent_nulls(child, parent_nulls)?;
        fields.push(masked_field(field, masked.data_type()));
        columns.push(masked);
    }

    let schema = Arc::new(Schema::new(fields));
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
