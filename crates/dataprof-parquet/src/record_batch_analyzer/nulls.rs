//! Batch-local validity shared by row observers and column kernels.
use arrow::array::cast::AsArray;
use arrow::array::{Array, ArrayRef, BooleanBufferBuilder, make_array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::*;
use arrow::record_batch::RecordBatch;
use dataprof_core::{ColumnNullMatcher, DataProfilerError, NullValues};

use super::logical_arrow_type;

pub(crate) fn classify_batch(
    batch: &RecordBatch,
    values: &NullValues,
    containers: &[Option<&[bool]>],
    scalars: &[Option<&[bool]>],
) -> Result<(Vec<ArrayRef>, Vec<usize>), DataProfilerError> {
    batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .enumerate()
        .map(|(i, (field, array))| {
            classify(
                array,
                values.for_column(field.name()),
                containers.get(i).copied().flatten(),
                scalars.get(i).copied().flatten(),
            )
        })
        .collect()
}

// Keep source-missing counts separate from effective null counts. Only
// allocate a new bitmap on the first additional match. Values stay shared.
pub(super) fn classify(
    array: &ArrayRef,
    matcher: &ColumnNullMatcher,
    containers: Option<&[bool]>,
    scalars: Option<&[bool]>,
) -> Result<(ArrayRef, usize), DataProfilerError> {
    let logical = logical_arrow_type(array.data_type());
    let array = if &logical == array.data_type() {
        array.clone()
    } else {
        arrow::compute::cast(array, &logical)?
    };
    let mut missing = array.logical_null_count();
    let mut extra = None;
    let mut mark = |i: usize| {
        let bits = extra.get_or_insert_with(|| {
            let mut bits = BooleanBufferBuilder::new(array.len());
            if let Some(validity) = array.nulls() {
                bits.append_buffer(validity.inner());
            } else {
                bits.append_n(array.len(), true);
            }
            bits
        });
        bits.set_bit(i, false);
    };
    macro_rules! scan {
        ($values:expr, $v:ident, $matches:expr) => {{
            for (i, value) in $values.iter().enumerate() {
                if let Some($v) = value
                    && $matches
                {
                    mark(i);
                }
            }
        }};
    }
    macro_rules! fixed {
        ($ty:ty,$scale:expr) => {
            scan!(
                array.as_primitive::<$ty>(),
                v,
                matcher.matches_decimal128(i128::from(v), $scale)
            )
        };
    }
    // A container or typed scalar that crossed as text keeps its kind here.
    let text_null = |i: usize, value: &str| {
        !containers.is_some_and(|c| c[i])
            && !scalars.is_some_and(|s| s[i])
            && matcher.is_text_null(value)
    };
    match logical {
        DataType::Utf8 => {
            for (i, value) in array.as_string::<i32>().iter().enumerate() {
                if let Some(v) = value
                    && text_null(i, v)
                {
                    mark(i);
                }
            }
        }
        DataType::LargeUtf8 => {
            for (i, value) in array.as_string::<i64>().iter().enumerate() {
                if let Some(v) = value
                    && text_null(i, v)
                {
                    mark(i);
                }
            }
        }
        DataType::Float32 => scan!(
            array.as_primitive::<Float32Type>(),
            v,
            if v.is_nan() {
                missing += 1;
                true
            } else {
                matcher.matches_f32(v)
            }
        ),
        DataType::Float64 => scan!(
            array.as_primitive::<Float64Type>(),
            v,
            if v.is_nan() {
                missing += 1;
                true
            } else {
                matcher.matches_f64(v)
            }
        ),
        _ if !matcher.has_numbers() => {}
        DataType::Int8 => fixed!(Int8Type, 0),
        DataType::Int16 => fixed!(Int16Type, 0),
        DataType::Int32 => fixed!(Int32Type, 0),
        DataType::Int64 => fixed!(Int64Type, 0),
        DataType::UInt8 => fixed!(UInt8Type, 0),
        DataType::UInt16 => fixed!(UInt16Type, 0),
        DataType::UInt32 => fixed!(UInt32Type, 0),
        DataType::UInt64 => fixed!(UInt64Type, 0),
        DataType::Decimal32(_, scale) => fixed!(Decimal32Type, scale),
        DataType::Decimal64(_, scale) => fixed!(Decimal64Type, scale),
        DataType::Decimal128(_, scale) => fixed!(Decimal128Type, scale),
        DataType::Decimal256(_, scale) => scan!(
            array.as_primitive::<Decimal256Type>(),
            v,
            matcher.matches_decimal256(v, scale)
        ),
        _ => {}
    }
    if let Some(mut bits) = extra {
        let validity = Some(NullBuffer::new(bits.finish()));
        let data = array.to_data().into_builder().nulls(validity).build()?;
        return Ok((make_array(data), missing));
    }
    Ok((array, missing))
}
