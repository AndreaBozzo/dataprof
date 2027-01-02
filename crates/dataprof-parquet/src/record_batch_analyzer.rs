//! Shared utilities for analyzing Apache Arrow RecordBatches.

use arrow::array::cast::AsArray;
use arrow::array::*;
use arrow::buffer::NullBuffer;
use arrow::record_batch::RecordBatch;
use arrow::util::display::ArrayFormatter;
use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataProfilerError, DataType, IsoQualityConfig, Locale,
    NativeType, SemanticHintBinding, SemanticHints,
};
use dataprof_metrics::stats::canonical_value::{RowCells, RowFingerprint};
mod nulls;
use dataprof_metrics::{
    CardinalityEstimator, ColumnPlan, ColumnRetention, ColumnState, GroupTracker, LexicalTally,
    ParsedNumber, TemporalPairTracker, TimelinessClockMode, TimelinessTallies, TimelinessWindow,
    spill_largest_exact_sets,
};
use dataprof_metrics::{RowCompletenessSummary, RowDuplicateSummary};
use dataprof_runtime::{RowCompletenessTracker, RowSignature, RowUniquenessTracker};
use dataprof_runtime::{
    scan::{FinishedEvidence, Scan},
    streaming_stats::FinishedStreamingCollection,
};
use nulls::classify_batch;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;

/// Strip the physical encoding a writer chose and return the logical type the
/// column actually holds.
///
/// A `pandas` categorical arrives as `Dictionary(Int8, Utf8)` and a pyarrow
/// `string_view` as `Utf8View`, but both hold the same values as the plain
/// `Utf8` a different writer would have produced. Profiling them by their
/// physical type made the same sixty strings report `integer` with a numeric
/// block through one writer and `string` with a length block through another —
/// the output contract failing on a file dataprof reads today.
///
/// Only encodings are stripped. A type that needs a decision of its own —
/// nested types (#637), binary (#645) — keeps its identity and is decided
/// there.
pub fn logical_arrow_type(data_type: &arrow::datatypes::DataType) -> arrow::datatypes::DataType {
    use arrow::datatypes::DataType as ArrowDataType;

    match data_type {
        // The dictionary is a compression of the value array, not a type.
        ArrowDataType::Dictionary(_, values) => logical_arrow_type(values),
        ArrowDataType::RunEndEncoded(_, values) => logical_arrow_type(values.data_type()),
        // View layouts differ from their contiguous twins in buffer layout only.
        ArrowDataType::Utf8View => ArrowDataType::Utf8,
        ArrowDataType::BinaryView => ArrowDataType::Binary,
        // Half precision has no arm of its own; f32 holds every f16 exactly.
        ArrowDataType::Float16 => ArrowDataType::Float32,
        other => other.clone(),
    }
}

/// The type a column profiles as when its Arrow type alone decides it, or
/// `None` when it has no native arm here and the profile types it from
/// whatever text reaches the accumulator.
///
/// Containers are decided here as [`DataType::Nested`] and never rendered: a
/// struct, list or map reaches the profile as its counts only (#637).
///
/// `None` is not the same claim as "the values decide". It covers the cases
/// that behave differently, and a caller who cannot read values needs
/// [`sampling_can_decide_type`] to tell them apart:
///
/// - text (`Utf8`/`LargeUtf8`), where the rendering *is* the value, so
///   re-inference answers and reading a sample can change the answer;
/// - binary, where the rendering is hex and re-inference is refused outright —
///   the profile declares `String` (#645);
/// - any other type without an arm, which reaches the profile as Arrow's
///   display string and is re-inferred from it.
///
/// Both the profiler and `infer_schema()` read this one list, so the fast
/// schema path and the full profiler cannot name a column's type differently
/// (#693).
///
/// Pass a type that has been through [`logical_arrow_type`]: this maps the
/// logical type, not the physical encoding.
pub fn data_type_from_arrow_type(arrow_type: &arrow::datatypes::DataType) -> Option<DataType> {
    use arrow::datatypes::DataType as ArrowDataType;

    match arrow_type {
        ArrowDataType::Float64 | ArrowDataType::Float32 => Some(DataType::Float),
        ArrowDataType::Int64
        | ArrowDataType::Int32
        | ArrowDataType::Int16
        | ArrowDataType::Int8
        | ArrowDataType::UInt64
        | ArrowDataType::UInt32
        | ArrowDataType::UInt16
        | ArrowDataType::UInt8 => Some(DataType::Integer),
        ArrowDataType::Date32 | ArrowDataType::Date64 | ArrowDataType::Timestamp(_, _) => {
            Some(DataType::Date)
        }
        ArrowDataType::Decimal32(_, _)
        | ArrowDataType::Decimal64(_, _)
        | ArrowDataType::Decimal128(_, _)
        | ArrowDataType::Decimal256(_, _) => Some(DataType::Float),
        ArrowDataType::Duration(_) => Some(DataType::Integer),
        ArrowDataType::Boolean => Some(DataType::Boolean),
        ArrowDataType::Struct(_)
        | ArrowDataType::List(_)
        | ArrowDataType::LargeList(_)
        | ArrowDataType::ListView(_)
        | ArrowDataType::LargeListView(_)
        | ArrowDataType::FixedSizeList(_, _)
        | ArrowDataType::Map(_, _) => Some(DataType::Nested),
        _ => None,
    }
}

/// The name pyarrow prints for the type of `field`, which is how a report
/// records an Arrow column's declared type (#906).
///
/// It follows Arrow C++'s `DataType::ToString`, the spelling pyarrow users see
/// (`decimal128(12, 2)`, `timestamp[us, tz=UTC]`, `list<item: int64>`), rather
/// than arrow-rs's `Display`, which is not the same and has changed between
/// arrow-rs releases. A report field must not move with a dependency bump.
///
/// It takes the field, not the type, because two parts of the name live on
/// the field in arrow-rs: a dictionary's ordering, and an extension type,
/// which a field declares in its metadata over a storage type. A column of
/// `pa.uuid()` is `extension<arrow.uuid>`, not the `fixed_size_binary[16]`
/// that stores it. pyarrow appends the parameters of a parameterized
/// extension (`arrow.fixed_shape_tensor[value_type=int32, shape=[2,2]]`),
/// which it parses from the extension's own metadata; this spells the
/// extension's name only.
pub fn arrow_type_name(field: &arrow::datatypes::Field) -> String {
    let mut name = String::new();
    write_field_type(&mut name, field);
    name
}

/// The metadata key under which a field names its extension type, from the
/// Arrow columnar format's extension type specification.
const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// The type of `field`: the extension it declares, or else its Arrow type.
fn write_field_type(out: &mut String, field: &arrow::datatypes::Field) {
    match field.metadata().get(EXTENSION_NAME_KEY) {
        Some(extension) => {
            let _ = write!(out, "extension<{extension}>");
        }
        None => write_arrow_type_name(
            out,
            field.data_type(),
            field.dict_is_ordered().unwrap_or(false),
        ),
    }
}

fn write_arrow_type_name(out: &mut String, data_type: &arrow::datatypes::DataType, ordered: bool) {
    use arrow::datatypes::{DataType as T, IntervalUnit, TimeUnit, UnionMode};

    let unit = |unit: &TimeUnit| match unit {
        TimeUnit::Second => "s",
        TimeUnit::Millisecond => "ms",
        TimeUnit::Microsecond => "us",
        TimeUnit::Nanosecond => "ns",
    };
    // A child is spelled `name: type`, with ` not null` when it cannot hold one.
    let child = |out: &mut String, field: &arrow::datatypes::Field| {
        let _ = write!(out, "{}: ", field.name());
        write_field_type(out, field);
        if !field.is_nullable() {
            out.push_str(" not null");
        }
    };
    match data_type {
        T::Null => out.push_str("null"),
        T::Boolean => out.push_str("bool"),
        T::Int8 => out.push_str("int8"),
        T::Int16 => out.push_str("int16"),
        T::Int32 => out.push_str("int32"),
        T::Int64 => out.push_str("int64"),
        T::UInt8 => out.push_str("uint8"),
        T::UInt16 => out.push_str("uint16"),
        T::UInt32 => out.push_str("uint32"),
        T::UInt64 => out.push_str("uint64"),
        T::Float16 => out.push_str("halffloat"),
        T::Float32 => out.push_str("float"),
        T::Float64 => out.push_str("double"),
        T::Timestamp(u, None) => {
            let _ = write!(out, "timestamp[{}]", unit(u));
        }
        T::Timestamp(u, Some(tz)) => {
            let _ = write!(out, "timestamp[{}, tz={tz}]", unit(u));
        }
        T::Date32 => out.push_str("date32[day]"),
        T::Date64 => out.push_str("date64[ms]"),
        T::Time32(u) => {
            let _ = write!(out, "time32[{}]", unit(u));
        }
        T::Time64(u) => {
            let _ = write!(out, "time64[{}]", unit(u));
        }
        T::Duration(u) => {
            let _ = write!(out, "duration[{}]", unit(u));
        }
        T::Interval(IntervalUnit::YearMonth) => out.push_str("month_interval"),
        T::Interval(IntervalUnit::DayTime) => out.push_str("day_time_interval"),
        T::Interval(IntervalUnit::MonthDayNano) => out.push_str("month_day_nano_interval"),
        T::Binary => out.push_str("binary"),
        T::FixedSizeBinary(width) => {
            let _ = write!(out, "fixed_size_binary[{width}]");
        }
        T::LargeBinary => out.push_str("large_binary"),
        T::BinaryView => out.push_str("binary_view"),
        T::Utf8 => out.push_str("string"),
        T::LargeUtf8 => out.push_str("large_string"),
        T::Utf8View => out.push_str("string_view"),
        T::List(item) | T::ListView(item) | T::LargeList(item) | T::LargeListView(item) => {
            out.push_str(match data_type {
                T::List(_) => "list<",
                T::ListView(_) => "list_view<",
                T::LargeList(_) => "large_list<",
                _ => "large_list_view<",
            });
            child(out, item);
            out.push('>');
        }
        T::FixedSizeList(item, size) => {
            out.push_str("fixed_size_list<");
            child(out, item);
            let _ = write!(out, ">[{size}]");
        }
        T::Struct(fields) => {
            out.push_str("struct<");
            for (index, field) in fields.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                child(out, field);
            }
            out.push('>');
        }
        T::Union(fields, mode) => {
            out.push_str(match mode {
                UnionMode::Sparse => "sparse_union<",
                UnionMode::Dense => "dense_union<",
            });
            for (index, (type_id, field)) in fields.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                child(out, field);
                let _ = write!(out, "={type_id}");
            }
            out.push('>');
        }
        T::Dictionary(indices, values) => {
            out.push_str("dictionary<values=");
            write_arrow_type_name(out, values, false);
            out.push_str(", indices=");
            write_arrow_type_name(out, indices, false);
            let _ = write!(out, ", ordered={}>", u8::from(ordered));
        }
        T::Decimal32(precision, scale) => {
            let _ = write!(out, "decimal32({precision}, {scale})");
        }
        T::Decimal64(precision, scale) => {
            let _ = write!(out, "decimal64({precision}, {scale})");
        }
        T::Decimal128(precision, scale) => {
            let _ = write!(out, "decimal128({precision}, {scale})");
        }
        T::Decimal256(precision, scale) => {
            let _ = write!(out, "decimal256({precision}, {scale})");
        }
        T::Map(entries, keys_sorted) => {
            // The key and the item are spelled as types, each followed by its
            // field name in parentheses when it is not the standard one.
            out.push_str("map<");
            match entries.data_type() {
                T::Struct(pair) if pair.len() == 2 => {
                    for (index, (field, standard)) in pair.iter().zip(["key", "value"]).enumerate()
                    {
                        if index > 0 {
                            out.push_str(", ");
                        }
                        write_field_type(out, field);
                        if field.name() != standard {
                            let _ = write!(out, " ('{}')", field.name());
                        }
                    }
                }
                // arrow-rs refuses a map whose entries are not a two-field
                // struct, so this spells whatever the entries are rather than
                // invent a key and an item.
                other => write_arrow_type_name(out, other, false),
            }
            if *keys_sorted {
                out.push_str(", keys_sorted");
            }
            out.push('>');
        }
        T::RunEndEncoded(run_ends, values) => {
            out.push_str("run_end_encoded<run_ends: ");
            write_arrow_type_name(out, run_ends.data_type(), false);
            out.push_str(", values: ");
            write_field_type(out, values);
            out.push('>');
        }
    }
}

/// Whether reading a sample of this column's values can decide its type.
///
/// The question `infer_schema()` asks before it pays for a read, kept next to
/// the map it refines rather than restated by each caller — the same list in
/// two places is what #661 removed from the profiler itself.
///
/// True only for text. A native arm or a container needs no values, and binary
/// reaches the profile as hex, which re-inference is never asked to read, so a
/// read cannot move the answer off `String`.
///
/// Pass a type that has been through [`logical_arrow_type`].
pub fn sampling_can_decide_type(arrow_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as ArrowDataType;

    data_type_from_arrow_type(arrow_type).is_none()
        && matches!(arrow_type, ArrowDataType::Utf8 | ArrowDataType::LargeUtf8)
}

/// Full-stream duplicate-row tracking over Arrow batches.
///
/// Row signatures use the same length-prefixed encoding as the incremental
/// engine's `StreamingColumnCollection::process_record`, with a null slot
/// contributing an empty value — so on inputs both engines can read (CSV),
/// duplicate counts agree across engines. Columns fold in schema order,
/// which is stable across the batches of one source.
///
/// When a column's values cannot be rendered (an Arrow type without a
/// formatter or, for a nested type, a row encoding), tracking disables itself and [`Self::summary`] returns `None`
/// — the duplicate component reads "not assessed". Substituting placeholder
/// values instead would fabricate or mask duplicates, which is worse than
/// admitting the metric was skipped; and the profile as a whole must not
/// fail over an auxiliary metric.
#[derive(Default)]
struct BatchRowTracker {
    tracker: RowUniquenessTracker,
    completeness: RowCompletenessTracker,
    /// Rows with no Arrow/struct/NaN typed null (before text null-token matching).
    typed_completeness: RowCompletenessTracker,
    disabled: bool,
}

impl BatchRowTracker {
    /// A tracker that counts duplicate rows exactly up to `limit` distinct
    /// rows. See [`RowUniquenessTracker::with_exact_limit`].
    pub(crate) fn with_exact_limit(limit: Option<usize>) -> Self {
        Self {
            tracker: RowUniquenessTracker::with_exact_limit(limit),
            ..Self::default()
        }
    }

    pub(crate) fn observe_batch(
        &mut self,
        batch: &RecordBatch,
        classified: &[ArrayRef],
        container_markers: &[Option<&[bool]>],
        ignored_for_row: &[bool],
    ) {
        if self.disabled {
            return;
        }
        if observe_batch_rows(
            &mut self.tracker,
            &mut self.completeness,
            &mut self.typed_completeness,
            batch,
            classified,
            container_markers,
            ignored_for_row,
        )
        .is_err()
        {
            self.disabled = true;
        }
    }

    /// Heap the exact set of row signatures holds against the memory budget:
    /// none when the caller set the limit (#1292). See
    /// [`RowUniquenessTracker::budgeted_exact_bytes`].
    pub(crate) fn exact_bytes(&self) -> usize {
        self.tracker.budgeted_exact_bytes()
    }

    /// Keep the exact sets, the columns' and then the row tracker's, within
    /// `budget` bytes, spilling the largest first. See
    /// [`spill_largest_exact_sets`].
    pub(crate) fn bound_exact_sets(
        &mut self,
        columns: &mut [&mut CardinalityEstimator],
        budget: usize,
    ) {
        let rows = self.tracker.budgeted_exact_bytes();
        let held = spill_largest_exact_sets(columns, budget.saturating_sub(rows)) + rows;
        if held > budget {
            self.tracker.spill();
        }
    }

    /// Full-stream row-duplicate counts; `None` when no rows were seen or a
    /// batch could not be signed (partial counts would be misleading).
    pub(crate) fn summary(&self) -> Option<RowDuplicateSummary> {
        if self.disabled {
            return None;
        }
        self.tracker.summary()
    }

    /// Full-stream complete-record counts; `None` under the same conditions
    /// as [`Self::summary`] — a batch that could not be rendered leaves the
    /// count short, and a short count is worse than an absent one.
    pub(crate) fn completeness_summary(&self) -> Option<RowCompletenessSummary> {
        if self.disabled {
            return None;
        }
        self.completeness.summary()
    }

    pub(crate) fn typed_completeness_summary(&self) -> Option<RowCompletenessSummary> {
        if self.disabled {
            return None;
        }
        self.typed_completeness.summary()
    }
}

/// Each budgeted column's distinct-count estimator, in column order rather than
/// the map's hash order, so a tie between equal sets always spills the same one.
fn in_column_order<'a>(
    analyzers: &'a mut HashMap<String, ColumnAnalyzer>,
    order: &[String],
) -> Vec<&'a mut CardinalityEstimator> {
    let mut by_name: HashMap<&str, &'a mut ColumnAnalyzer> = analyzers
        .iter_mut()
        .map(|(name, analyzer)| (name.as_str(), analyzer))
        .collect();
    order
        .iter()
        .filter_map(|name| by_name.remove(name.as_str()))
        .filter_map(|a| a.state.budgeted_distinct_mut())
        .collect()
}

/// Whether a value of this type can hold a map, at any depth.
fn holds_map(data_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as ArrowDataType;

    match data_type {
        ArrowDataType::Map(_, _) => true,
        ArrowDataType::List(field)
        | ArrowDataType::LargeList(field)
        | ArrowDataType::ListView(field)
        | ArrowDataType::LargeListView(field)
        | ArrowDataType::FixedSizeList(field, _) => holds_map(field.data_type()),
        ArrowDataType::Struct(fields) => fields.iter().any(|field| holds_map(field.data_type())),
        ArrowDataType::Union(fields, _) => {
            fields.iter().any(|(_, field)| holds_map(field.data_type()))
        }
        ArrowDataType::Dictionary(_, values) => holds_map(values),
        ArrowDataType::RunEndEncoded(_, values) => holds_map(values.data_type()),
        _ => false,
    }
}

/// The value with every map's entries sorted by key, then by value, at any
/// depth (#943).
///
/// Arrow stores a map's entries in the order they were written, and the row
/// format encodes them in that order, but neither Arrow nor Parquet gives the
/// order a meaning: `{a: 1, b: 2}` and `{b: 2, a: 1}` are one value. Sorting
/// permutes entries only inside each map, so every array keeps its length and
/// a parent's offsets into it stay valid; a container that holds a map is
/// rebuilt around its sorted children.
fn sort_map_entries(data: ArrayData) -> Result<ArrayData, DataProfilerError> {
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::DataType as ArrowDataType;
    use arrow::row::{RowConverter, SortField};

    if !holds_map(data.data_type()) {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(sort_map_entries)
        .collect::<Result<Vec<_>, _>>()?;
    let data = data.into_builder().child_data(children).build()?;
    let ArrowDataType::Map(field, ordered) = data.data_type().clone() else {
        return Ok(data);
    };

    let map = MapArray::from(data);
    let entries = map.entries();
    let converter = RowConverter::new(vec![
        SortField::new(entries.column(0).data_type().clone()),
        SortField::new(entries.column(1).data_type().clone()),
    ])?;
    let rows = converter.convert_columns(entries.columns())?;
    let mut indices = Vec::with_capacity(entries.len());
    let mut offsets = Vec::with_capacity(map.len() + 1);
    offsets.push(0i32);
    for window in map.value_offsets().windows(2) {
        let mut slot: Vec<u32> = (window[0] as u32..window[1] as u32).collect();
        slot.sort_by(|a, b| rows.row(*a as usize).cmp(&rows.row(*b as usize)));
        indices.extend(slot);
        offsets.push(indices.len() as i32);
    }
    let sorted = arrow::compute::take(entries, &UInt32Array::from(indices), None)?;
    let sorted = MapArray::try_new(
        field,
        OffsetBuffer::new(offsets.into()),
        sorted.as_struct().clone(),
        map.nulls().cloned(),
        ordered,
    )?;
    Ok(sorted.into_data())
}

fn row_signature_error(error: impl std::error::Error + Send + Sync + 'static) -> DataProfilerError {
    DataProfilerError::arrow_with_source(format!("row signature formatting failed: {error}"), error)
}

/// Fold every row of a batch into the tracker as a canonical signature.
/// See [`BatchRowTracker`] for the encoding and failure contract.
fn observe_batch_rows(
    tracker: &mut RowUniquenessTracker,
    completeness: &mut RowCompletenessTracker,
    typed_completeness: &mut RowCompletenessTracker,
    batch: &RecordBatch,
    classified: &[ArrayRef],
    container_markers: &[Option<&[bool]>],
    ignored_for_row: &[bool],
) -> Result<(), DataProfilerError> {
    use arrow::datatypes::DataType as ArrowDataType;
    use arrow::util::display::{ArrayFormatter, FormatOptions};

    use arrow::row::{RowConverter, Rows, SortField};

    /// How a column's floating-point `NaN` cells are found.
    enum FloatValues {
        None,
        F32(ArrayRef),
        F64(ArrayRef),
        /// A dictionary, run-end-encoded or half-precision float column. Its
        /// formatter already reads each row's value at its physical index, and
        /// a float renders as `NaN` only when it is one, so the rendered text
        /// decides without decoding the column into a dense copy.
        Rendered,
    }

    impl FloatValues {
        fn is_nan(&self, row: usize, rendered: &str) -> bool {
            match self {
                Self::None => false,
                Self::Rendered => rendered == "NaN",
                Self::F32(array) => array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .is_some_and(|a| !a.is_null(row) && a.value(row).is_nan()),
                Self::F64(array) => array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .is_some_and(|a| !a.is_null(row) && a.value(row).is_nan()),
            }
        }
    }

    /// How one column's values enter the row signature.
    enum FieldText<'a> {
        /// A NullArray has no validity buffer; every slot is null.
        Null,
        /// An ignored nested column: excluded from the row signature and
        /// never null-like when non-null.
        IgnoredNested,
        Display {
            formatter: ArrayFormatter<'a>,
            kind: CellKind,
            floats: FloatValues,
        },
        /// A nested value in the Arrow row format, written as hex. Its
        /// display string cannot stand in for it: `["p, q"]` and `["p", "q"]`
        /// both display as `[p, q]`, and a list holding one null displays as
        /// an empty list (#767). The row format encodes the value itself, so
        /// equal rows are equal values, once every map has its entries sorted
        /// (#943). It holds no per-converter state, so the same value encodes
        /// the same in every batch.
        Rows(Rows),
    }

    fn cell_kind_for_arrow(data_type: &ArrowDataType) -> CellKind {
        match logical_arrow_type(data_type) {
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => {
                CellKind::Text
            }
            ArrowDataType::Int8
            | ArrowDataType::Int16
            | ArrowDataType::Int32
            | ArrowDataType::Int64
            | ArrowDataType::UInt8
            | ArrowDataType::UInt16
            | ArrowDataType::UInt32
            | ArrowDataType::UInt64 => CellKind::Integer,
            ArrowDataType::Float32 => CellKind::Float32,
            ArrowDataType::Float64 | ArrowDataType::Float16 => CellKind::Float64,
            ArrowDataType::Decimal32(_, _)
            | ArrowDataType::Decimal64(_, _)
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _) => CellKind::Decimal,
            ArrowDataType::Boolean => CellKind::Boolean,
            ArrowDataType::Date32
            | ArrowDataType::Date64
            | ArrowDataType::Time32(_)
            | ArrowDataType::Time64(_)
            | ArrowDataType::Timestamp(_, _)
            | ArrowDataType::Duration(_) => CellKind::Temporal,
            other if other.is_nested() => CellKind::Container,
            _ => CellKind::OtherScalar,
        }
    }

    // Null must render as an empty field, matching the incremental engine —
    // the default formatter would render a visible placeholder.
    let options = FormatOptions::default().with_null("");
    let fields: Vec<FieldText> = batch
        .columns()
        .iter()
        .enumerate()
        .map(|(column_index, column)| {
            let ignored = ignored_for_row.get(column_index).copied().unwrap_or(false);
            let logical = logical_arrow_type(column.data_type());
            match &logical {
                ArrowDataType::Null => Ok(FieldText::Null),
                data_type if data_type.is_nested() => {
                    if ignored {
                        return Ok(FieldText::IgnoredNested);
                    }
                    // The row format takes a dictionary only of flat values, so a
                    // dictionary of nested values is encoded through its values.
                    let values = match column.data_type() {
                        ArrowDataType::Dictionary(_, values) => {
                            arrow::compute::cast(column, values)?
                        }
                        _ => column.clone(),
                    };
                    let values = make_array(sort_map_entries(values.to_data())?);
                    let converter =
                        RowConverter::new(vec![SortField::new(values.data_type().clone())])?;
                    Ok(FieldText::Rows(converter.convert_columns(&[values])?))
                }
                _ => {
                    let floats = match (&logical, column.data_type()) {
                        (_, ArrowDataType::Float32) => FloatValues::F32(column.clone()),
                        (_, ArrowDataType::Float64) => FloatValues::F64(column.clone()),
                        (ArrowDataType::Float32 | ArrowDataType::Float64, _) => {
                            FloatValues::Rendered
                        }
                        _ => FloatValues::None,
                    };
                    ArrayFormatter::try_new(column.as_ref(), &options)
                        .map_err(row_signature_error)
                        .map(|formatter| FieldText::Display {
                            formatter,
                            kind: cell_kind_for_arrow(&logical),
                            floats,
                        })
                }
            }
        })
        .collect::<Result<_, DataProfilerError>>()?;

    // Logical nulls, not the validity buffer: a dictionary key that points at
    // a null value is null too, and must stay a typed null rather than being
    // rendered into text before checking missingness.
    let nulls: Vec<_> = batch
        .columns()
        .iter()
        .map(|column| column.logical_nulls())
        .collect();

    let mut value_buffer = String::new();
    for row_index in 0..batch.num_rows() {
        let mut row_signature = RowSignature::default();
        let mut row_has_null = false;
        let mut row_has_missing = false;
        for (column_index, (field, nulls)) in fields.iter().zip(&nulls).enumerate() {
            let ignored = ignored_for_row.get(column_index).copied().unwrap_or(false);
            value_buffer.clear();
            let is_null = matches!(field, FieldText::Null)
                || nulls.as_ref().is_some_and(|nulls| nulls.is_null(row_index));
            if is_null {
                if !ignored {
                    row_signature.push_missing_field();
                }
                row_has_missing = true;
                row_has_null = true;
                continue;
            }
            match field {
                FieldText::Null => unreachable!("handled by is_null above"),
                FieldText::IgnoredNested => {
                    // Non-null nested value on an ignored column: never null-like
                    // and excluded from the row signature.
                }
                FieldText::Rows(rows) => {
                    push_hex(&mut value_buffer, rows.row(row_index));
                    row_signature.push_field(&value_buffer);
                    // A non-null nested value is never null-like.
                }
                FieldText::Display {
                    formatter,
                    kind,
                    floats,
                } => {
                    let present = classified[column_index].is_valid(row_index);
                    row_has_null |= !present;
                    if ignored {
                        if matches!(floats, FloatValues::Rendered) {
                            write!(value_buffer, "{}", formatter.value(row_index))
                                .map_err(row_signature_error)?;
                        }
                        row_has_missing |= floats.is_nan(row_index, &value_buffer);
                    } else {
                        write!(value_buffer, "{}", formatter.value(row_index))
                            .map_err(row_signature_error)?;
                        let is_container = container_markers
                            .get(column_index)
                            .and_then(|markers| *markers)
                            .is_some_and(|markers| markers[row_index]);
                        let cell = if floats.is_nan(row_index, &value_buffer) {
                            IngestedCell::nan()
                        } else if is_container {
                            IngestedCell::container(&value_buffer)
                        } else {
                            IngestedCell::present(&value_buffer, *kind)
                        };
                        row_signature.push_cell(cell, present);
                        row_has_missing |= cell.is_missing();
                    }
                }
            }
        }
        tracker.observe(row_signature.finish());
        completeness.observe(row_has_null);
        typed_completeness.observe(row_has_missing);
    }

    Ok(())
}

fn push_hex(out: &mut String, bytes: impl AsRef<[u8]>) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes.as_ref() {
        out.push(char::from(DIGITS[usize::from(byte >> 4)]));
        out.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
}

/// Analyzer for processing multiple RecordBatches and building column profiles.
///
/// The entry point for callers who already hold Arrow data and have no file to
/// point at. Feed every batch through [`RecordBatchAnalyzer::process_batch`],
/// then call [`RecordBatchAnalyzer::to_profiles`] once; the statistics are
/// accumulated across batches, so profiling one batch of 300 rows and three
/// batches of 100 gives the same answer.
///
/// Column order follows the schema, and
/// [`RecordBatchAnalyzer::initialize_schema`] seeds it up front. Call it
/// explicitly when a source may yield no batches at all, so a schema-bearing
/// but empty dataset still profiles to its columns with zero counts instead of
/// to no columns.
///
/// Import this type from `dataprof_parquet` with its `arrow` feature and
/// use an Arrow dependency compatible with `60.1.0`.
///
/// With a fallible Arrow reader, initialize from its schema and apply `?`
/// to each item before calling [`Self::process_batch`]. Reader errors
/// convert to [`DataProfilerError`] with the Arrow error as their source.
/// Analyzer errors already carry their category and any underlying cause.
///
/// For a quality gate, combine the column profiles, quality inputs, and
/// source metadata with [`dataprof_runtime::ReportAssembler`]. The
/// [Rust guide](https://docs.rs/dataprof/latest/dataprof/#profile-arrow-record-batches)
/// shows the assembly and evaluation steps.
///
/// # Examples
///
/// ```
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use std::sync::Arc;
///
/// use arrow::array::{Int32Array, StringArray};
/// use arrow::datatypes::{DataType, Field, Schema};
/// use arrow::record_batch::RecordBatch;
/// use dataprof_parquet::RecordBatchAnalyzer;
///
/// let schema = Arc::new(Schema::new(vec![
///     Field::new("id", DataType::Int32, false),
///     Field::new("city", DataType::Utf8, true),
/// ]));
/// let batch = RecordBatch::try_new(
///     schema.clone(),
///     vec![
///         Arc::new(Int32Array::from(vec![1, 2, 3])),
///         Arc::new(StringArray::from(vec![Some("Rome"), None, Some("Milan")])),
///     ],
/// )?;
///
/// let mut analyzer = RecordBatchAnalyzer::new();
/// analyzer.initialize_schema(schema.as_ref())?;
/// analyzer.process_batch(&batch)?;
///
/// assert_eq!(analyzer.total_rows(), 3);
///
/// let profiles = analyzer.to_profiles(false, false, None);
/// let names: Vec<&str> = profiles.iter().map(|profile| profile.name.as_str()).collect();
/// assert_eq!(names, ["id", "city"]);
/// assert_eq!(profiles[1].null_count, 1);
/// # Ok(())
/// # }
/// ```
pub struct RecordBatchAnalyzer {
    column_analyzers: HashMap<String, ColumnAnalyzer>,
    column_order: Vec<String>,
    /// Whether a schema has been initialized, which an empty projection does
    /// without adding any column.
    schema_initialized: bool,
    struct_parent_null_columns: BTreeSet<String>,
    pub(crate) scan: Scan,
    csv_text: bool,
    track_rows: bool,
    row_fingerprint: RowFingerprint,
    row_tracker: BatchRowTracker,
    key_tracker: dataprof_runtime::CompositeKeyTracker,
    groups: Option<GroupTracker<BatchGroupState>>,
    temporal_pairs: TemporalPairTracker,
    timeliness_window: TimelinessWindow,
    timeliness_clock_mode: TimelinessClockMode,
    options: AnalysisOptions,
    /// Bytes the exact distinct sets may hold before they spill.
    exact_sets_budget: usize,
    /// Threads one batch may use, read once: the system's own count can cost
    /// a file read.
    threads: usize,
}

/// Independent work of one batch. Each column's state is its own, so the
/// order they run in cannot change a result.
enum BatchJob<'a, 'work> {
    /// The caller's own work, such as decoding the next batch.
    Alongside(&'a mut (dyn FnMut() + Send + 'work)),
    /// Sign every row for the duplicate and completeness counts.
    Rows(&'a mut BatchRowTracker),
    Column(usize, &'a mut ColumnAnalyzer),
}

/// What one thread collects over the columns it took. The hashes are added up
/// per thread, so a wide batch does not hold one set per column.
#[derive(Default)]
struct ColumnResults {
    rows: Vec<RowCells>,
    error: Option<(usize, DataProfilerError)>,
}

/// Cells worth one more thread. Profiling this many takes over half a
/// millisecond, several times what starting a thread does.
const CELLS_PER_THREAD: usize = 4096;

/// Per-group accumulator for Arrow batch analysis, storing column states in
/// `RecordBatchAnalyzer::column_order` order.
struct BatchGroupState {
    rows: usize,
    columns: Vec<ColumnState>,
}

impl BatchGroupState {
    fn merge_from(&mut self, other: Self) {
        self.rows += other.rows;
        for (own, incoming) in self.columns.iter_mut().zip(&other.columns) {
            own.merge(incoming);
        }
    }
}

/// What the exact distinct sets of an Arrow-batch profile may hold before they
/// spill: 80% of 512 MB, the columnar engine's default memory limit. A fully
/// distinct column holds up to ~19 MB of fingerprints before it spills on its
/// own, so without a budget a wide table of such columns grows by that much
/// per column.
const DEFAULT_EXACT_SETS_BUDGET: usize = 512 * 1024 * 1024 * 80 / 100;

/// A validity change alone does not move the profiler's null count if every
/// newly masked value is already counted as null (a text marker or NaN).
fn masks_counted_value(
    child: &ArrayRef,
    row_nulls: &NullBuffer,
    matcher: &dataprof_core::ColumnNullMatcher,
) -> Result<bool, DataProfilerError> {
    let (values, _) = nulls::classify(child, matcher, None, None)?;
    Ok(row_nulls
        .iter()
        .enumerate()
        .any(|(i, valid)| !valid && values.is_valid(i)))
}

// The caller has already matched the declared Arrow type.
fn downcast_array<T: Array + 'static>(array: &dyn Array) -> Result<&T, DataProfilerError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| DataProfilerError::MetricsCalculationError {
            message: format!(
                "Internal error: failed to downcast an array of type {}",
                array.data_type()
            ),
        })
}

impl RecordBatchAnalyzer {
    pub fn new() -> Self {
        let (timeliness_window, timeliness_clock_mode) =
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None);
        Self {
            column_analyzers: HashMap::new(),
            column_order: Vec::new(),
            schema_initialized: false,
            struct_parent_null_columns: BTreeSet::new(),
            scan: Scan::new(None),
            csv_text: false,
            track_rows: true,
            row_fingerprint: RowFingerprint::default(),
            row_tracker: BatchRowTracker::default(),
            key_tracker: dataprof_runtime::CompositeKeyTracker::default(),
            groups: None,
            temporal_pairs: TemporalPairTracker::default(),
            timeliness_window,
            timeliness_clock_mode,
            options: AnalysisOptions::default(),
            exact_sets_budget: DEFAULT_EXACT_SETS_BUDGET,
            threads: AnalysisOptions::default().worker_threads(),
        }
    }

    /// Set the null vocabulary before initializing the schema.
    pub fn null_values(mut self, values: dataprof_core::NullValues) -> Self {
        self.options = self.options.with_null_values(values);
        self
    }

    pub fn with_semantic_hints(mut self, hints: &SemanticHints) -> Self {
        self.options = self.options.with_semantic_hints(hints.clone());
        self.temporal_pairs = TemporalPairTracker::new(&hints.temporal_pairs);
        if !self.column_order.is_empty() {
            self.temporal_pairs.register_columns(&self.column_order);
        }
        self
    }

    /// Count duplicate rows exactly up to `limit` distinct rows, before any
    /// batch is processed. See [`RowUniquenessTracker::with_exact_limit`].
    pub fn with_duplicate_rows_exact_limit(mut self, limit: Option<usize>) -> Self {
        self.row_tracker = BatchRowTracker::with_exact_limit(limit);
        self
    }

    /// Configure the analyzer before the Arrow schema is initialized.
    ///
    /// Replaces every analysis setting, including semantic hints and the
    /// duplicate-rows limit set by earlier builder calls, so call it first and
    /// apply [`Self::with_semantic_hints`] or
    /// [`Self::with_duplicate_rows_exact_limit`] after it.
    pub fn with_analysis_options(mut self, options: &AnalysisOptions) -> Self {
        let (window, mode) =
            TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date());
        self.options = options.clone();
        self.threads = options.worker_threads();
        // Only quality reads the row counts, and signing a row renders every
        // cell of it again (#1563).
        self.track_rows = options.include_quality();
        self.row_tracker = BatchRowTracker::with_exact_limit(options.duplicate_rows_exact_limit());
        self.key_tracker = dataprof_runtime::CompositeKeyTracker::new(options);
        self.groups = options.group_by().map(|column| {
            GroupTracker::new(column, options.group_limit()).without_written_patterns()
        });
        self.timeliness_window = window;
        self.timeliness_clock_mode = mode;
        self.temporal_pairs = TemporalPairTracker::new(&options.semantic_hints().temporal_pairs);
        if !self.column_order.is_empty() {
            self.temporal_pairs.register_columns(&self.column_order);
        }
        self
    }

    #[doc(hidden)]
    pub fn with_scan(mut self, scan: Scan) -> Self {
        self.scan = scan;
        self
    }

    #[doc(hidden)]
    pub fn scan(&mut self) -> &mut Scan {
        &mut self.scan
    }

    // CSV supplies undeclared raw text. Keep its lexical plan.
    pub(crate) fn csv(
        scan: Scan,
        options: &AnalysisOptions,
        names: &[String],
        memory_limit_mb: usize,
    ) -> Self {
        let mut analyzer = Self::new().with_analysis_options(options).with_scan(scan);
        analyzer.csv_text = true;
        analyzer.schema_initialized = true;
        analyzer.exact_sets_budget = memory_limit_mb.saturating_mul(1024 * 1024) / 100 * 80;
        analyzer.column_order = names.to_vec();
        analyzer.temporal_pairs.register_columns(names);
        for name in names {
            let plan = ColumnPlan::from_options(name, options, Some(analyzer.timeliness_window));
            analyzer.column_analyzers.insert(
                name.clone(),
                ColumnAnalyzer {
                    data_type: arrow::datatypes::DataType::Utf8,
                    state: ColumnState::bind(plan),
                },
            );
        }
        analyzer
    }

    #[cfg(test)]
    pub(crate) fn column_state(&self, name: &str) -> &ColumnState {
        self.column_analyzers[name].state()
    }

    /// Number of group buckets currently retained in memory (0 when not
    /// grouping or once the group cap is exceeded).
    #[doc(hidden)]
    pub fn groups_held_count(&self) -> usize {
        self.groups
            .as_ref()
            .map_or(0, GroupTracker::held_bucket_count)
    }

    /// Move retained evidence in declared order. Public borrowed reads
    /// remain available until the caller chooses this consuming finish.
    #[doc(hidden)]
    pub fn finish(
        mut self,
        retain_quality: bool,
    ) -> Result<(Scan, FinishedEvidence), DataProfilerError> {
        let duplicates = self.row_duplicate_summary();
        let completeness = self.row_completeness_summary();
        let keys = self.composite_key_summaries()?;
        for analyzer in self.column_analyzers.values() {
            analyzer.state.validate_value_counts()?;
        }
        let groups = if let Some(groups) = self.groups.take() {
            let column_order = self.column_order.clone();
            let skip_statistics = !self.options.include_statistics();
            let skip_patterns = !self.options.include_patterns();
            let locale = self.options.locale();
            let hints = self.options.semantic_hints();
            let group_sensitive = self
                .column_analyzers
                .get(groups.column())
                .and_then(|analyzer| analyzer.state.sensitive_pattern(locale));
            Some(groups.finish_with_sensitive(
                locale,
                group_sensitive.as_deref(),
                BatchGroupState::merge_from,
                |group| {
                    let profiles = column_order
                        .iter()
                        .zip(group.columns)
                        .map(|(name, state)| {
                            state
                                .finish_with(
                                    name,
                                    skip_statistics,
                                    skip_patterns,
                                    locale,
                                    hints.is_identifier_column(name),
                                )
                                .profile
                        })
                        .collect();
                    (group.rows, profiles)
                },
            )?)
        } else {
            None
        };
        let row_fingerprint = self.row_fingerprint.finish(
            self.column_analyzers
                .iter()
                .filter(|(name, _)| !self.options.is_row_ignored(name))
                .map(|(_, c)| &c.state),
        );
        let states = self.column_order.into_iter().map(|name| {
            let column = self
                .column_analyzers
                .remove(&name)
                .expect("column order and analyzers must stay in sync");
            (name, column.into_state())
        });
        let mut columns = FinishedStreamingCollection::from_states(
            states,
            &self.options,
            retain_quality,
            TimelinessTallies {
                columns: HashMap::new(),
                pairs: if retain_quality {
                    self.temporal_pairs.finish()
                } else {
                    HashMap::new()
                },
                clock_mode: self.timeliness_clock_mode,
                window: self.timeliness_window,
            },
            duplicates,
            completeness,
            keys,
        );
        columns.row_fingerprint = row_fingerprint;
        columns.groups = groups;
        let mut evidence = FinishedEvidence::new(columns, retain_quality);
        evidence.struct_parent_null_columns = self.struct_parent_null_columns;
        Ok((self.scan, evidence))
    }

    /// Initialize column analyzers from a known Arrow schema.
    ///
    /// Parquet readers may yield no record batch for a zero-row file. Seeding
    /// from metadata preserves that file's columns with zero counts instead of
    /// collapsing a schema-bearing dataset into a zero-column report.
    pub fn initialize_schema(
        &mut self,
        schema: &arrow::datatypes::Schema,
    ) -> Result<(), DataProfilerError> {
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        self.options.validate_null_values(&names)?;
        self.options.validate_row_ignore_columns(&names)?;
        self.initialize_projected_schema(schema)
    }

    /// Seeds the analyzer from a projected schema without checking named
    /// null rules against it: the caller has already validated them against
    /// the full source schema, where an override may name a column the
    /// projection leaves out.
    #[doc(hidden)]
    pub fn initialize_projected_schema(
        &mut self,
        schema: &arrow::datatypes::Schema,
    ) -> Result<(), DataProfilerError> {
        let names: Vec<String> = schema
            .fields()
            .iter()
            .map(|field| field.name().to_string())
            .collect();
        dataprof_core::validate_unique_column_names(&names, "Arrow/Parquet schema")?;

        self.options.validate_threads()?;
        self.options.validate_unique_count_exact_limits(&names)?;
        self.options.validate_unique_keys(&names)?;
        self.options.validate_value_counts(&names)?;
        self.options.validate_group_by(&names)?;
        for field in schema.fields() {
            let logical = logical_arrow_type(field.data_type());
            if self.key_tracker.contains(field.name())
                && !dataprof_metrics::stats::canonical_value::supports_arrow_type(&logical)
            {
                self.key_tracker.unsupported_field(field.name());
            }
            validate_value_counts_type(&self.options, field.name(), &logical)?;
            validate_group_by_type(&self.options, field.name(), &logical)?;
            let column_name = field.name().to_string();
            let exact_limit = self.options.unique_count_exact_limit(&column_name);
            let value_counts_limit = self.options.value_counts_limit(&column_name);
            let bounds = self.options.value_bounds().get(&column_name).copied();
            let track_sensitivity = self.options.needs_sensitivity_check(&column_name);
            let matcher = self.options.null_values().for_column(&column_name).clone();
            if let Entry::Vacant(entry) = self.column_analyzers.entry(column_name.clone()) {
                self.column_order.push(column_name.clone());
                // Every caller of this analyzer holds a declared Arrow schema:
                // a Parquet file's, or the one an Arrow producer exported. The
                // declaration is the field as given, before
                // `logical_arrow_type` strips its encoding (#906).
                let analyzer = ColumnAnalyzer::from_parts(
                    column_name,
                    field.data_type(),
                    matcher,
                    exact_limit,
                    value_counts_limit,
                    bounds,
                    track_sensitivity,
                    self.timeliness_window,
                    Some(NativeType::new(NativeType::ARROW, arrow_type_name(field))),
                );
                entry.insert(analyzer);
            }
        }
        self.temporal_pairs.register_columns(&self.column_order);
        self.key_tracker.summaries()?;
        self.schema_initialized = true;
        Ok(())
    }

    pub fn process_batch(&mut self, batch: &RecordBatch) -> Result<(), DataProfilerError> {
        self.process_batch_with_container_markers(batch, &[])
    }

    /// Whether [`Self::process_batch_alongside`] has a second thread to give.
    pub(crate) fn is_parallel(&self) -> bool {
        self.threads > 1
    }

    /// [`Self::process_batch`] while `alongside` runs, once, on one of the
    /// same threads. It does not run when the batch is refused before its
    /// columns are read.
    pub(crate) fn process_batch_alongside(
        &mut self,
        batch: &RecordBatch,
        alongside: &mut (dyn FnMut() + Send),
    ) -> Result<(), DataProfilerError> {
        self.observe_batch(batch, &[], &[], &[], Some(alongside))
    }

    /// Apply a top-level struct's row mask and record which columns gain
    /// counted nulls. Call on the validated rows and columns being profiled.
    pub fn mask_struct_parent_nulls(
        &mut self,
        batch: &RecordBatch,
        row_nulls: &NullBuffer,
    ) -> Result<RecordBatch, DataProfilerError> {
        let masked = crate::apply_row_nulls(batch, row_nulls)?;
        if row_nulls.null_count() == 0 {
            return Ok(masked);
        }
        let schema = batch.schema();
        for ((field, child), masked_child) in schema
            .fields()
            .iter()
            .zip(batch.columns())
            .zip(masked.columns())
        {
            if !self.struct_parent_null_columns.contains(field.name())
                && masked_child.logical_null_count() > child.logical_null_count()
                && masks_counted_value(
                    child,
                    row_nulls,
                    self.options.null_values().for_column(field.name()),
                )?
            {
                self.struct_parent_null_columns.insert(field.name().clone());
            }
        }
        Ok(masked)
    }

    /// Columns that gained nulls while applying a top-level struct row mask.
    pub fn into_struct_parent_null_columns(self) -> BTreeSet<String> {
        self.struct_parent_null_columns
    }

    /// Process a batch whose text columns may hold serialized containers.
    ///
    /// Markers follow the batch's column order and row offsets. An empty slice
    /// means no markers; otherwise it must have one entry per column, with
    /// each present entry holding one flag per row of a string column. A true
    /// flag tags a non-null cell as a container in the row signature. Column
    /// statistics and completeness still see the original Arrow values.
    pub fn process_batch_with_container_markers(
        &mut self,
        batch: &RecordBatch,
        container_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        self.process_batch_with_markers(batch, container_markers, &[], &[])
    }

    /// [`Self::process_batch_with_container_markers`], plus typed scalar and
    /// typed number markers in the same layout. A true scalar flag tags a
    /// non-null cell that was a boolean, temporal or infinite number before it
    /// became text, so a configured text null vocabulary leaves it present. A
    /// true number flag tags a finite typed number that crossed as text on a
    /// mixed-column fallback, so text-only heuristics such as
    /// `dot_grouped_count` skip it while numeric null matching still runs.
    #[doc(hidden)]
    pub fn process_batch_with_markers(
        &mut self,
        batch: &RecordBatch,
        container_markers: &[Option<&[bool]>],
        scalar_markers: &[Option<&[bool]>],
        number_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        self.observe_batch(
            batch,
            container_markers,
            scalar_markers,
            number_markers,
            None,
        )
    }

    fn observe_batch(
        &mut self,
        batch: &RecordBatch,
        container_markers: &[Option<&[bool]>],
        scalar_markers: &[Option<&[bool]>],
        number_markers: &[Option<&[bool]>],
        alongside: Option<&mut (dyn FnMut() + Send)>,
    ) -> Result<(), DataProfilerError> {
        for (label, layout) in [
            ("container", container_markers),
            ("scalar", scalar_markers),
            ("number", number_markers),
        ] {
            if !layout.is_empty() && layout.len() != batch.num_columns() {
                return Err(DataProfilerError::invalid_config(
                    &format!("{label} markers must match the batch's column count"),
                    "Supply one marker entry per column or an empty slice.",
                ));
            }
            for (column_index, markers) in layout.iter().enumerate() {
                let Some(markers) = markers else { continue };
                if markers.len() != batch.num_rows() {
                    return Err(DataProfilerError::invalid_config(
                        &format!(
                            "{label} markers for column {column_index} must match the batch's row count"
                        ),
                        "Supply one flag per row.",
                    ));
                }
                if !sampling_can_decide_type(&logical_arrow_type(
                    batch.column(column_index).data_type(),
                )) {
                    return Err(DataProfilerError::invalid_config(
                        &format!(
                            "{label} markers for column {column_index} require a string column"
                        ),
                        "Use None for a non-string column.",
                    ));
                }
            }
        }
        if !self.schema_initialized {
            self.initialize_schema(batch.schema().as_ref())?;
        }
        let (classified, missing) = classify_batch(
            batch,
            self.options.null_values(),
            container_markers,
            scalar_markers,
        )?;
        if self.key_tracker.is_enabled() {
            self.observe_key_batch(batch, &classified, container_markers)?;
        }
        if self.temporal_pairs.is_enabled() {
            self.observe_temporal_pairs_batch(batch, &classified, container_markers)?;
        }
        self.scan.advance(batch.num_rows());

        // Typed scalars, like typed numbers, were not written as text. Nor were
        // the dates of a batch that is cast to the text type an earlier one fixed.
        let schema = batch.schema();
        let non_text: Vec<Option<Vec<bool>>> = (0..batch.num_columns())
            .map(|index| {
                let column = &classified[index];
                // An unknown column has no analyzer and is refused below.
                if logical_arrow_type(column.data_type()).is_temporal()
                    && self
                        .column_analyzers
                        .get(schema.field(index).name())
                        .is_some_and(|analyzer| analyzer.data_type != *column.data_type())
                {
                    return Some(vec![true; column.len()]);
                }
                let of = |layout: &[Option<&'_ [bool]>]| {
                    layout.get(index).copied().flatten().map(<[bool]>::to_vec)
                };
                match (of(scalar_markers), of(number_markers)) {
                    (Some(scalars), Some(numbers)) => Some(
                        scalars
                            .iter()
                            .zip(numbers)
                            .map(|(&scalar, number)| scalar || number)
                            .collect(),
                    ),
                    (flags, None) | (None, flags) => flags,
                }
            })
            .collect();
        let non_text: Vec<Option<&[bool]>> = non_text.iter().map(Option::as_deref).collect();

        // The longest work first, so no thread starts it when the rest is done.
        let mut jobs = Vec::with_capacity(classified.len() + 2);
        if let Some(work) = alongside {
            jobs.push(BatchJob::Alongside(work));
        }
        if self.track_rows {
            jobs.push(BatchJob::Rows(&mut self.row_tracker));
        }
        let schema = batch.schema();
        let mut analyzers: HashMap<&str, &mut ColumnAnalyzer> = self
            .column_analyzers
            .iter_mut()
            .map(|(name, analyzer)| (name.as_str(), analyzer))
            .collect();
        for (index, field) in schema.fields().iter().enumerate() {
            let analyzer = analyzers.remove(field.name().as_str()).ok_or_else(|| {
                DataProfilerError::invalid_config(
                    &format!(
                        "the batch column {:?} is repeated or was not in the first batch",
                        field.name()
                    ),
                    "Give every batch of one source the same columns.",
                )
            })?;
            jobs.push(BatchJob::Column(index, analyzer));
        }
        if let Some(name) = analyzers.keys().min() {
            return Err(DataProfilerError::invalid_config(
                &format!("the batch has no column {name:?}, which the first batch had"),
                "Give every batch of one source the same columns.",
            ));
        }

        let ignored_for_row: Vec<bool> = schema
            .fields()
            .iter()
            .map(|field| self.options.is_row_ignored(field.name()))
            .collect();
        let csv_text = self.csv_text;
        let observe_column = |column_index: usize,
                              analyzer: &mut ColumnAnalyzer,
                              rows: &mut [RowCells]|
         -> Result<(), DataProfilerError> {
            let column = &classified[column_index];
            let track_row_fp = !ignored_for_row[column_index];
            if track_row_fp {
                analyzer.state.begin_row_hashes();
            }
            if csv_text {
                observe_utf8_array(&mut analyzer.state, column.as_ref(), missing[column_index])?;
                if track_row_fp {
                    analyzer.state.finish_row_hashes(column.as_ref(), rows);
                }
                return Ok(());
            }
            if container_markers.get(column_index).is_some_and(|markers| {
                markers.is_some_and(|markers| markers.iter().any(|&marked| marked))
            }) {
                analyzer.state.withhold_fingerprint();
                analyzer.state.mark_value_counts_unsupported();
            }
            // A later batch may carry a column in another type; profile it in
            // the type the first batch fixed, as `process_array` does.
            let non_text = non_text[column_index];
            if column.data_type() != &analyzer.data_type {
                let decoded = arrow::compute::cast(column.as_ref(), &analyzer.data_type)?;
                observe_decoded_array(
                    &mut analyzer.state,
                    decoded.as_ref(),
                    missing[column_index],
                    non_text,
                )?;
            } else {
                observe_decoded_array(
                    &mut analyzer.state,
                    column.as_ref(),
                    missing[column_index],
                    non_text,
                )?;
            }
            if track_row_fp {
                analyzer.state.finish_row_hashes(column.as_ref(), rows);
            }
            Ok(())
        };
        let cells = batch.num_rows().saturating_mul(classified.len());
        let results = crate::workers::run(
            self.threads.min(1 + cells / CELLS_PER_THREAD),
            jobs,
            ColumnResults::default,
            |results, job| match job {
                BatchJob::Alongside(work) => work(),
                BatchJob::Rows(tracker) => {
                    tracker.observe_batch(batch, &classified, container_markers, &ignored_for_row);
                }
                BatchJob::Column(index, analyzer) => {
                    // Jobs come in column order, so a later column's error
                    // would not be the one reported.
                    if results.error.is_some() {
                        return;
                    }
                    results
                        .rows
                        .resize_with(batch.num_rows(), RowCells::default);
                    if let Err(error) = observe_column(index, analyzer, &mut results.rows) {
                        results.error = Some((index, error));
                    }
                }
            },
        );
        let mut rows: Vec<RowCells> = Vec::new();
        let mut failed: Option<(usize, DataProfilerError)> = None;
        for result in results {
            if let Some((index, error)) = result.error
                && failed.as_ref().is_none_or(|(first, _)| index < *first)
            {
                failed = Some((index, error));
            }
            if rows.is_empty() {
                rows = result.rows;
            } else {
                for (row, part) in rows.iter_mut().zip(result.rows) {
                    row.absorb(part);
                }
            }
        }
        if let Some((_, error)) = failed {
            return Err(error);
        }
        // A batch without columns still has rows.
        rows.resize_with(batch.num_rows(), RowCells::default);
        for row in &mut rows {
            self.row_fingerprint.observe(row);
        }
        if self.groups.is_some() {
            self.observe_groups_batch(batch, &classified, &missing, container_markers, &non_text)?;
        }

        let held: usize = self
            .column_analyzers
            .values()
            .map(|analyzer| analyzer.state.budgeted_exact_bytes())
            .sum::<usize>()
            + self.row_tracker.exact_bytes();
        if held > self.exact_sets_budget {
            let mut columns = in_column_order(&mut self.column_analyzers, &self.column_order);
            self.row_tracker
                .bound_exact_sets(&mut columns, self.exact_sets_budget);
        }
        Ok(())
    }

    pub fn total_rows(&self) -> usize {
        self.scan.rows()
    }

    fn new_batch_group(&self) -> BatchGroupState {
        let include_statistics = self.options.include_statistics();
        let include_patterns = self.options.include_patterns();
        let columns = self
            .column_order
            .iter()
            .map(|name| {
                let analyzer = &self.column_analyzers[name];
                analyzer.group_state_template(
                    self.options.group_value_bounds().get(name).copied(),
                    self.options.group_unique_count_exact_limit(name),
                    include_statistics,
                    include_patterns,
                )
            })
            .collect();
        BatchGroupState { rows: 0, columns }
    }

    fn observe_groups_batch(
        &mut self,
        batch: &RecordBatch,
        classified: &[ArrayRef],
        missing: &[usize],
        container_markers: &[Option<&[bool]>],
        number_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        let Some(mut groups) = self.groups.take() else {
            return Ok(());
        };
        let result = (|| -> Result<(), DataProfilerError> {
            let schema = batch.schema();
            let Some(key_col_idx) = schema
                .fields()
                .iter()
                .position(|field| field.name() == groups.column())
            else {
                return Ok(());
            };
            let key_analyzer = &self.column_analyzers[groups.column()];
            let key_array_storage: Option<ArrayRef> = if !self.csv_text
                && classified[key_col_idx].data_type() != &key_analyzer.data_type
            {
                Some(arrow::compute::cast(
                    classified[key_col_idx].as_ref(),
                    &key_analyzer.data_type,
                )?)
            } else {
                None
            };
            let key_array: &dyn Array = key_array_storage
                .as_deref()
                .unwrap_or_else(|| classified[key_col_idx].as_ref());
            let key_containers = container_markers.get(key_col_idx).copied().flatten();

            let Some(per_bucket) =
                groups
                    .classify_arrow_column(key_array, key_containers, || self.new_batch_group())?
            else {
                return Ok(());
            };

            let num_rows = batch.num_rows();
            let col_indices: Vec<usize> = schema
                .fields()
                .iter()
                .map(|field| {
                    self.column_order
                        .iter()
                        .position(|name| name == field.name())
                        .expect("schema initialization creates every column")
                })
                .collect();

            for (bucket_idx, row_indices) in per_bucket.into_iter().enumerate() {
                if row_indices.is_empty() {
                    continue;
                }
                let group = groups.group_mut(bucket_idx);
                group.rows += row_indices.len();

                let whole_batch = row_indices.len() == num_rows;
                let take_indices = (!whole_batch).then(|| UInt32Array::from(row_indices.clone()));

                for (batch_col_idx, column) in classified.iter().enumerate() {
                    let order_idx = col_indices[batch_col_idx];
                    let state = &mut group.columns[order_idx];
                    let field_name = schema.field(batch_col_idx).name();
                    let analyzer = &self.column_analyzers[field_name];
                    let col_containers = container_markers.get(batch_col_idx).copied().flatten();
                    let col_numbers = number_markers.get(batch_col_idx).copied().flatten();

                    let containers =
                        col_containers
                            .filter(|_| !self.csv_text)
                            .map_or(0, |markers| {
                                let marked = |r: usize| markers[r] && column.is_valid(r);
                                if whole_batch {
                                    (0..num_rows).filter(|&r| marked(r)).count()
                                } else {
                                    row_indices.iter().filter(|&&r| marked(r as usize)).count()
                                }
                            });
                    if containers > 0 {
                        // A mixed column can hold containers alone in one group.
                        // A column whose first batch fixed another type reads
                        // them as nulls, so they are no values there.
                        if matches!(
                            analyzer.data_type,
                            arrow::datatypes::DataType::Utf8
                                | arrow::datatypes::DataType::LargeUtf8
                                | arrow::datatypes::DataType::Utf8View
                        ) {
                            state.add_containers(containers);
                        }
                        state.withhold_fingerprint();
                        state.mark_value_counts_unsupported();
                    }

                    if whole_batch {
                        if self.csv_text {
                            observe_utf8_array(state, column.as_ref(), missing[batch_col_idx])?;
                        } else if column.data_type() != &analyzer.data_type {
                            let decoded =
                                arrow::compute::cast(column.as_ref(), &analyzer.data_type)?;
                            observe_decoded_array(
                                state,
                                decoded.as_ref(),
                                missing[batch_col_idx],
                                col_numbers,
                            )?;
                        } else {
                            observe_decoded_array(
                                state,
                                column.as_ref(),
                                missing[batch_col_idx],
                                col_numbers,
                            )?;
                        }
                        continue;
                    }

                    // Fast zero-copy path for Utf8 / LargeUtf8 (all CSV and string columns).
                    let raw_col = batch.column(batch_col_idx);
                    let all_nulls_are_missing =
                        missing[batch_col_idx] == column.logical_null_count();
                    if self.csv_text {
                        let strings = downcast_array::<StringArray>(column.as_ref())?;
                        observe_string_rows(
                            state,
                            strings,
                            raw_col.as_ref(),
                            &row_indices,
                            all_nulls_are_missing,
                            None,
                        );
                        continue;
                    }
                    if column.data_type() == &analyzer.data_type {
                        match column.data_type() {
                            arrow::datatypes::DataType::Utf8 => {
                                let strings = downcast_array::<StringArray>(column.as_ref())?;
                                observe_string_rows(
                                    state,
                                    strings,
                                    raw_col.as_ref(),
                                    &row_indices,
                                    all_nulls_are_missing,
                                    col_numbers,
                                );
                                continue;
                            }
                            arrow::datatypes::DataType::LargeUtf8 => {
                                let strings = downcast_array::<LargeStringArray>(column.as_ref())?;
                                observe_string_rows(
                                    state,
                                    strings,
                                    raw_col.as_ref(),
                                    &row_indices,
                                    all_nulls_are_missing,
                                    col_numbers,
                                );
                                continue;
                            }
                            _ => {}
                        }
                    }

                    let indices = take_indices.as_ref().expect("partial batch has indices");
                    let taken = arrow::compute::take(column.as_ref(), indices, None)?;
                    let taken = if taken.data_type() != &analyzer.data_type {
                        arrow::compute::cast(taken.as_ref(), &analyzer.data_type)?
                    } else {
                        taken
                    };
                    let effective_nulls = taken.logical_null_count();
                    let group_missing = if all_nulls_are_missing {
                        effective_nulls
                    } else {
                        count_source_missing(raw_col.as_ref(), &row_indices, effective_nulls)
                    };
                    let group_non_text: Option<Vec<bool>> = col_numbers
                        .map(|flags| row_indices.iter().map(|&r| flags[r as usize]).collect());
                    observe_decoded_array(
                        state,
                        taken.as_ref(),
                        group_missing,
                        group_non_text.as_deref(),
                    )?;
                }
            }
            Ok(())
        })();
        self.groups = Some(groups);
        result
    }

    fn observe_key_batch(
        &mut self,
        batch: &RecordBatch,
        classified: &[ArrayRef],
        container_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        let schema = batch.schema();
        let mut fields = Vec::new();
        for (index, field) in schema.fields().iter().enumerate() {
            if !self.key_tracker.contains(field.name()) {
                continue;
            }
            if container_markers.get(index).is_some_and(|markers| {
                markers.is_some_and(|markers| markers.iter().any(|&marked| marked))
            }) {
                self.key_tracker.unsupported_field(field.name());
            }
            let values = classified[index].as_ref();
            let text = if self.csv_text {
                Some(downcast_array::<StringArray>(values)?)
            } else {
                None
            };
            fields.push((field.name(), values, text));
        }
        for row in 0..batch.num_rows() {
            for &(name, values, text) in &fields {
                if let Some(strings) = text {
                    self.key_tracker.present_text_field(
                        name,
                        (!strings.is_null(row)).then(|| strings.value(row)),
                        false,
                    );
                } else {
                    self.key_tracker.present_arrow_field(name, values, row)?;
                }
            }
            self.key_tracker.finish_row();
        }
        Ok(())
    }

    fn observe_temporal_pairs_batch(
        &mut self,
        batch: &RecordBatch,
        classified: &[ArrayRef],
        container_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        use arrow::datatypes::DataType as ArrowDataType;

        enum TemporalField<'a> {
            Utf8(&'a StringArray),
            LargeUtf8(&'a LargeStringArray),
            Formatted(ArrayFormatter<'a>, &'a dyn Array),
        }

        let schema = batch.schema();
        let mut decoded_storage: Vec<(usize, String, ArrayRef)> = Vec::new();
        for (index, field) in schema.fields().iter().enumerate() {
            if !self.temporal_pairs.tracks_column(field.name()) {
                continue;
            }
            let logical = logical_arrow_type(field.data_type());
            if matches!(
                logical,
                ArrowDataType::Null
                    | ArrowDataType::Binary
                    | ArrowDataType::LargeBinary
                    | ArrowDataType::FixedSizeBinary(_)
            ) || data_type_from_arrow_type(&logical) == Some(DataType::Nested)
            {
                continue;
            }
            // A Date64 is a calendar date, though it is formatted with a
            // midnight time that pairs would compare (#1471).
            let logical = match logical {
                ArrowDataType::Date64 => ArrowDataType::Date32,
                other => other,
            };
            let array = &classified[index];
            let decoded = if array.data_type() != &logical {
                arrow::compute::cast(array, &logical)?
            } else {
                array.clone()
            };
            decoded_storage.push((index, field.name().clone(), decoded));
        }
        if decoded_storage.is_empty() {
            return Ok(());
        }
        let mut fields: Vec<(usize, &str, TemporalField<'_>)> =
            Vec::with_capacity(decoded_storage.len());
        for (index, name, array) in &decoded_storage {
            let tf = match array.data_type() {
                ArrowDataType::Utf8 => TemporalField::Utf8(downcast_array(array.as_ref())?),
                ArrowDataType::LargeUtf8 => {
                    TemporalField::LargeUtf8(downcast_array(array.as_ref())?)
                }
                _ => {
                    let fmt = ArrayFormatter::try_new(array.as_ref(), &Default::default())?;
                    TemporalField::Formatted(fmt, array.as_ref())
                }
            };
            fields.push((*index, name.as_str(), tf));
        }

        let mut buffer = String::new();
        for row in 0..batch.num_rows() {
            for (index, name, field) in &fields {
                let is_container = container_markers
                    .get(*index)
                    .and_then(|markers| *markers)
                    .is_some_and(|markers| markers[row]);
                if is_container {
                    self.temporal_pairs.record_present_text(name, None);
                    continue;
                }
                match field {
                    TemporalField::Utf8(array) => {
                        let value = (!array.is_null(row)).then(|| array.value(row));
                        self.temporal_pairs.record_present_text(name, value);
                    }
                    TemporalField::LargeUtf8(array) => {
                        let value = (!array.is_null(row)).then(|| array.value(row));
                        self.temporal_pairs.record_present_text(name, value);
                    }
                    TemporalField::Formatted(formatter, array) => {
                        if array.is_null(row) {
                            self.temporal_pairs.record_present_text(name, None);
                        } else {
                            buffer.clear();
                            write!(buffer, "{}", formatter.value(row))
                                .map_err(DataProfilerError::arrow_error_from)?;
                            self.temporal_pairs.record_present_text(name, Some(&buffer));
                        }
                    }
                }
            }
            self.temporal_pairs.finish_row();
        }
        Ok(())
    }

    /// Full-stream repeat counts for the requested groups.
    pub fn composite_key_summaries(
        &self,
    ) -> Result<Vec<dataprof_runtime::CompositeKeySummary>, DataProfilerError> {
        self.key_tracker.summaries()
    }

    /// Full-stream row-duplicate counts, or `None` when no rows were seen, the
    /// batches could not be signed (see the internal `BatchRowTracker`), or the
    /// analysis options leave out the quality metrics.
    pub fn row_duplicate_summary(&self) -> Option<RowDuplicateSummary> {
        self.row_tracker.summary()
    }

    /// Full-stream complete-record counts across every observed batch; `None`
    /// under the same conditions as [`Self::row_duplicate_summary`].
    pub fn row_completeness_summary(&self) -> Option<RowCompletenessSummary> {
        self.row_tracker.completeness_summary()
    }

    /// Full-stream complete-record counts based on Arrow/struct/NaN typed
    /// validity alone (before text null-vocabulary matching).
    #[doc(hidden)]
    pub fn typed_row_completeness_summary(&self) -> Option<RowCompletenessSummary> {
        self.row_tracker.typed_completeness_summary()
    }

    /// Typed-null count (Arrow logical nulls, struct parent nulls, and float
    /// `NaN`) for `column`, before text null-vocabulary matching.
    #[doc(hidden)]
    pub fn column_missing_count(&self, column: &str) -> Option<usize> {
        self.column_analyzers
            .get(column)
            .map(|analyzer| analyzer.state.missing_count())
    }

    /// Present-cell count for `column` before text null-vocabulary matching.
    #[doc(hidden)]
    pub fn column_present_count(&self, column: &str) -> Option<usize> {
        self.column_analyzers
            .get(column)
            .map(|analyzer| analyzer.state.present_count())
    }

    pub fn to_profiles(
        &self,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
    ) -> Vec<ColumnProfile> {
        self.to_profiles_with_hints(
            skip_statistics,
            skip_patterns,
            locale,
            &SemanticHints::default(),
        )
    }

    pub fn to_profiles_with_hints(
        &self,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        semantic_hints: &SemanticHints,
    ) -> Vec<ColumnProfile> {
        self.column_order
            .iter()
            .map(|name| {
                self.column_analyzers
                    .get(name)
                    .expect("column order and analyzers must stay in sync")
                    .to_column_profile(
                        name.clone(),
                        skip_statistics,
                        skip_patterns,
                        locale,
                        semantic_hints,
                    )
            })
            .collect()
    }

    /// Replace the declared type recorded for `column` (#906).
    ///
    /// For a caller whose batches came from a conversion rather than from
    /// the source's own Arrow schema, so the Arrow type is not what the
    /// source declared: a pandas `object` column reaches here with the type
    /// pyarrow inferred from its values. `None` records no declaration. A
    /// column the analyzer has not seen is ignored.
    pub fn set_native_type(&mut self, column: &str, native_type: Option<NativeType>) {
        if let Some(analyzer) = self.column_analyzers.get_mut(column) {
            analyzer.state.set_native_type(native_type.clone());
        }
        if let Some(groups) = &mut self.groups
            && let Some(pos) = self.column_order.iter().position(|name| name == column)
        {
            for group in groups.groups_mut() {
                group.columns[pos].set_native_type(native_type.clone());
            }
        }
    }

    pub fn create_sample_columns(&self) -> HashMap<String, Vec<String>> {
        let mut samples = HashMap::new();
        for (name, analyzer) in &self.column_analyzers {
            samples.insert(name.clone(), analyzer.state.sample_values().to_vec());
        }
        samples
    }

    /// Per-column lexical and quality counters accumulated over every processed
    /// value (#788 step 2).
    pub fn lexical_tallies(&self) -> HashMap<String, LexicalTally> {
        self.column_analyzers
            .iter()
            .map(|(name, analyzer)| (name.clone(), analyzer.state.lexical_tally().clone()))
            .collect()
    }

    /// Full-stream timeliness accumulators over every processed value and row
    /// (#788 step 4).
    pub fn timeliness_tallies(&self) -> TimelinessTallies {
        TimelinessTallies {
            columns: self
                .column_analyzers
                .iter()
                .map(|(name, analyzer)| (name.clone(), analyzer.state.date_statistics().clone()))
                .collect(),
            pairs: self.temporal_pairs.finish(),
            clock_mode: self.timeliness_clock_mode,
            window: self.timeliness_window,
        }
    }

    /// Exact value-driven semantic-hint evidence over every processed batch,
    /// derived from per-column [`LexicalTally`] counters (#788 step 3).
    pub fn semantic_hint_bindings(&self) -> Vec<SemanticHintBinding> {
        dataprof_metrics::compute_value_hint_bindings_from_tallies(
            &self.lexical_tallies(),
            self.options.semantic_hints(),
            true,
        )
    }
}

impl Default for RecordBatchAnalyzer {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ColumnAnalyzer {
    /// Logical Arrow type (physical encodings stripped once at construction).
    data_type: arrow::datatypes::DataType,
    state: ColumnState,
}

/// Whether this logical Arrow type renders as an encoding of its bytes (hex)
/// rather than as the values themselves (#645, #852).
fn renders_values_as_encoded_bytes(data_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as ArrowDataType;

    matches!(
        data_type,
        ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::FixedSizeBinary(_)
    )
}

fn is_decimal_arrow_type(data_type: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::DataType as ArrowDataType;

    matches!(
        data_type,
        ArrowDataType::Decimal32(_, _)
            | ArrowDataType::Decimal64(_, _)
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _)
    )
}

fn validate_value_counts_type(
    options: &AnalysisOptions,
    name: &str,
    logical: &arrow::datatypes::DataType,
) -> Result<(), DataProfilerError> {
    if options.value_counts_limit(name).is_some()
        && !dataprof_metrics::stats::canonical_value::supports_arrow_type(logical)
    {
        return Err(DataProfilerError::invalid_config(
            &format!("value_counts names column {name:?} with an unsupported value type"),
            "Choose scalar columns for value_counts.",
        ));
    }
    Ok(())
}

fn validate_group_by_type(
    options: &AnalysisOptions,
    name: &str,
    logical: &arrow::datatypes::DataType,
) -> Result<(), DataProfilerError> {
    if options.group_by() == Some(name)
        && !dataprof_metrics::stats::canonical_value::supports_arrow_type(logical)
    {
        return Err(DataProfilerError::invalid_config(
            &format!("group_by names column {name:?} with an unsupported value type"),
            "Choose a scalar column for group_by.",
        ));
    }
    Ok(())
}

fn count_source_missing(raw_col: &dyn Array, row_indices: &[u32], effective_nulls: usize) -> usize {
    if effective_nulls == 0 {
        return 0;
    }
    use arrow::datatypes::DataType as ArrowDataType;
    let count = match raw_col.data_type() {
        ArrowDataType::Null => row_indices.len(),
        ArrowDataType::Float32 => {
            let floats = raw_col.as_primitive::<arrow::datatypes::Float32Type>();
            row_indices
                .iter()
                .filter(|&&r| {
                    let r = r as usize;
                    floats.is_null(r) || floats.value(r).is_nan()
                })
                .count()
        }
        ArrowDataType::Float64 => {
            let floats = raw_col.as_primitive::<arrow::datatypes::Float64Type>();
            row_indices
                .iter()
                .filter(|&&r| {
                    let r = r as usize;
                    floats.is_null(r) || floats.value(r).is_nan()
                })
                .count()
        }
        _ => match raw_col.logical_nulls() {
            Some(nulls) => row_indices
                .iter()
                .filter(|&&r| nulls.is_null(r as usize))
                .count(),
            None => 0,
        },
    };
    count.min(effective_nulls)
}

fn observe_string_rows<O: OffsetSizeTrait>(
    state: &mut ColumnState,
    array: &GenericStringArray<O>,
    raw_col: &dyn Array,
    row_indices: &[u32],
    all_nulls_are_missing: bool,
    non_text: Option<&[bool]>,
) {
    let mut effective_nulls = 0usize;
    for &r in row_indices {
        let index = r as usize;
        if array.is_null(index) {
            effective_nulls += 1;
        } else if non_text.is_some_and(|flags| flags[index]) {
            state.observe_preclassified_present_non_text(array.value(index));
        } else {
            state.observe_preclassified_present(array.value(index));
        }
    }
    if effective_nulls > 0 {
        let source_missing = if all_nulls_are_missing {
            effective_nulls
        } else {
            count_source_missing(raw_col, row_indices, effective_nulls)
        };
        state.record_preclassified_nulls(effective_nulls, source_missing);
    }
}

impl ColumnAnalyzer {
    pub fn new(data_type: &arrow::datatypes::DataType) -> Self {
        Self::from_parts(
            String::new(),
            data_type,
            dataprof_core::ColumnNullMatcher::default(),
            None,
            None,
            None,
            false,
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None).0,
            None,
        )
    }

    /// Analyze standalone arrays as one named column, resolving the null
    /// vocabulary before the first array is read.
    pub fn new_with_options(
        name: &str,
        data_type: &arrow::datatypes::DataType,
        options: &AnalysisOptions,
    ) -> Result<Self, DataProfilerError> {
        options.validate_null_values(&[name.to_owned()])?;
        options.validate_value_counts_limits()?;
        validate_value_counts_type(options, name, &logical_arrow_type(data_type))?;
        Ok(Self::from_parts(
            name.to_owned(),
            data_type,
            options.null_values().for_column(name).clone(),
            options.unique_count_exact_limit(name),
            options.value_counts_limit(name),
            options.value_bounds().get(name).copied(),
            options.needs_sensitivity_check(name),
            TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date()).0,
            None,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn from_parts(
        name: String,
        data_type: &arrow::datatypes::DataType,
        matcher: dataprof_core::ColumnNullMatcher,
        exact_limit: Option<usize>,
        value_counts_limit: Option<usize>,
        bounds: Option<dataprof_core::ValueBounds>,
        track_sensitivity: bool,
        timeliness_window: TimelinessWindow,
        native_type: Option<NativeType>,
    ) -> Self {
        use dataprof_metrics::stats::canonical_value::supports_arrow_type;

        // The physical encoding is stripped once, here, so nothing
        // downstream has to know about dictionaries or view layouts.
        let data_type = logical_arrow_type(data_type);
        // `for_text` feeds every pack into the lexical tally; callers pass skip
        // flags at finish time via `to_column_profile`.
        let plan = ColumnPlan::for_text(name)
            .with_declared_type(data_type_from_arrow_type(&data_type))
            .with_native_type(native_type)
            .with_value_type(Some(data_type.to_string()))
            .with_decimal_values(is_decimal_arrow_type(&data_type))
            .with_encoded_bytes(renders_values_as_encoded_bytes(&data_type))
            .with_matcher(matcher)
            .with_timeliness_window(Some(timeliness_window))
            .with_retention(ColumnRetention::bounded(exact_limit))
            .with_value_bounds(bounds)
            .with_value_counts_limit(value_counts_limit)
            .with_track_sensitivity(track_sensitivity);
        let mut state = ColumnState::bind(plan);
        if !supports_arrow_type(&data_type) {
            state.withhold_fingerprint();
        }
        Self { data_type, state }
    }

    /// Borrow the underlying [`ColumnState`] accumulated by this analyzer.
    #[doc(hidden)]
    pub fn state(&self) -> &ColumnState {
        &self.state
    }

    /// Consume this analyzer and return its underlying [`ColumnState`].
    #[doc(hidden)]
    pub fn into_state(self) -> ColumnState {
        self.state
    }

    fn group_state_template(
        &self,
        bounds: Option<dataprof_core::ValueBounds>,
        exact_limit: usize,
        include_statistics: bool,
        include_patterns: bool,
    ) -> ColumnState {
        let mut plan = self.state.plan().clone();
        plan.value_bounds = bounds.or(plan.value_bounds);
        plan.include_statistics = include_statistics;
        plan.include_patterns = include_patterns;
        plan.include_value_quality = false;
        plan = plan.with_track_sensitivity(false);
        plan.retention = ColumnRetention::bounded(Some(exact_limit));
        let mut state = ColumnState::bind(plan);
        if !dataprof_metrics::stats::canonical_value::supports_arrow_type(&self.data_type) {
            state.withhold_fingerprint();
        }
        state
    }

    pub fn process_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        let decoded = if array.data_type() == &self.data_type {
            make_array(array.to_data())
        } else {
            arrow::compute::cast(array, &self.data_type)?
        };
        let (classified, missing) =
            nulls::classify(&decoded, &self.state.plan().matcher, None, None)?;
        observe_decoded_array(&mut self.state, classified.as_ref(), missing, None)
    }

    pub fn to_column_profile(
        &self,
        name: String,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        semantic_hints: &SemanticHints,
    ) -> ColumnProfile {
        self.state.finish_profile_with(
            &name,
            skip_statistics,
            skip_patterns,
            locale,
            semantic_hints.is_identifier_column(&name),
        )
    }
}

/// Dispatch one logical-type-decoded, batch-classified Arrow array into `state`
/// (#886).
fn observe_decoded_array(
    state: &mut ColumnState,
    array: &dyn Array,
    missing: usize,
    non_text: Option<&[bool]>,
) -> Result<(), DataProfilerError> {
    use arrow::datatypes::DataType as ArrowDataType;

    match array.data_type() {
        ArrowDataType::Null => {
            // Every slot of a NullArray is null, but is_null() is false on
            // all of them (no validity buffer), so the generic path below
            // would fabricate one string value per null slot.
            state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
        }
        // A container is counted and nothing more: every value-level
        // measurement of it would be a measurement of Arrow's display
        // string, which no other input path produces (#637).
        data_type if data_type_from_arrow_type(data_type) == Some(DataType::Nested) => {
            state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
        }
        ArrowDataType::Float64 => {
            observe_float64_array(state, downcast_array::<Float64Array>(array)?, missing);
        }
        ArrowDataType::Float32 => {
            observe_float32_array(state, downcast_array::<Float32Array>(array)?, missing);
        }
        ArrowDataType::Int64 => {
            observe_int64_array(state, downcast_array::<Int64Array>(array)?, missing);
        }
        ArrowDataType::Int32 => {
            observe_small_int_array(state, downcast_array::<Int32Array>(array)?, missing);
        }
        ArrowDataType::Int16 => {
            observe_small_int_array(state, downcast_array::<Int16Array>(array)?, missing);
        }
        ArrowDataType::Int8 => {
            observe_small_int_array(state, downcast_array::<Int8Array>(array)?, missing);
        }
        ArrowDataType::UInt64 => {
            observe_uint64_array(state, downcast_array::<UInt64Array>(array)?, missing);
        }
        ArrowDataType::UInt32 => {
            observe_small_int_array(state, downcast_array::<UInt32Array>(array)?, missing);
        }
        ArrowDataType::UInt16 => {
            observe_small_int_array(state, downcast_array::<UInt16Array>(array)?, missing);
        }
        ArrowDataType::UInt8 => {
            observe_small_int_array(state, downcast_array::<UInt8Array>(array)?, missing);
        }
        ArrowDataType::Utf8 => {
            observe_string_array(
                state,
                downcast_array::<StringArray>(array)?,
                missing,
                non_text,
            );
        }
        ArrowDataType::LargeUtf8 => {
            observe_string_array(
                state,
                downcast_array::<LargeStringArray>(array)?,
                missing,
                non_text,
            );
        }
        ArrowDataType::Boolean => {
            observe_boolean_array(state, downcast_array::<BooleanArray>(array)?, missing);
        }
        ArrowDataType::Date32 => {
            observe_date32_array(state, downcast_array::<Date32Array>(array)?, missing)?;
        }
        ArrowDataType::Date64 => {
            observe_date64_array(state, downcast_array::<Date64Array>(array)?, missing)?;
        }
        ArrowDataType::Timestamp(_, _) => {
            observe_timestamp_array(state, array, missing)?;
        }
        ArrowDataType::Binary => {
            observe_binary_array(state, downcast_array::<BinaryArray>(array)?, missing)?;
        }
        ArrowDataType::LargeBinary => {
            observe_binary_array(state, downcast_array::<LargeBinaryArray>(array)?, missing)?;
        }
        ArrowDataType::Decimal32(_, _) => {
            observe_decimal_array(state, downcast_array::<Decimal32Array>(array)?, missing)?;
        }
        ArrowDataType::Decimal64(_, _) => {
            observe_decimal_array(state, downcast_array::<Decimal64Array>(array)?, missing)?;
        }
        ArrowDataType::Decimal128(_, _) => {
            observe_decimal_array(state, downcast_array::<Decimal128Array>(array)?, missing)?;
        }
        ArrowDataType::Decimal256(_, _) => {
            observe_decimal_array(state, downcast_array::<Decimal256Array>(array)?, missing)?;
        }
        ArrowDataType::Duration(_) => {
            observe_duration_array(state, array, missing);
        }
        _ => {
            observe_generic_array(state, array, missing)?;
        }
    }

    // Text needs column-wide slash order. Float32 uses the same lossless
    // promotion as its numeric statistics and Parquet/Arrow parity. Last, so an
    // array the arms above refuse leaves no trace in the fingerprint.
    if !matches!(
        array.data_type(),
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Float32
    ) {
        state.update_arrow_fingerprint(array)?;
    }
    if !matches!(
        array.data_type(),
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8
    ) {
        state.update_arrow_value_counts(array)?;
    }

    Ok(())
}

fn observe_float64_array(state: &mut ColumnState, array: &Float64Array, missing: usize) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value = array.value(index);
            // NaN is already masked. Infinity remains present but invalid.
            let numeric = value.is_finite().then_some(ParsedNumber::Float(value));
            // `{:?}` keeps the decimal point on integral floats ("100.0",
            // not "100"), matching Python `str(float)`, JSON numbers, and
            // database float decoding so literal decimal scale agrees
            // across routes.
            text.clear();
            let _ = write!(text, "{value:?}");
            state.observe_preclassified_typed(&text, numeric, None);
        }
    }
}

fn observe_float32_array(state: &mut ColumnState, array: &Float32Array, missing: usize) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value_f64 = f64::from(array.value(index));
            let numeric = value_f64
                .is_finite()
                .then_some(ParsedNumber::Float(value_f64));
            // The promoted value, not the shortest Float32 text: median and
            // mode come from these samples, so they must read the number the
            // exact aggregates read. `{:?}` keeps the decimal point on
            // integral floats ("100.0") to match Float64 and text routes.
            text.clear();
            let _ = write!(text, "{value_f64:?}");
            state.observe_preclassified_typed(&text, numeric, Some(value_f64));
        }
    }
}

fn observe_int64_array(state: &mut ColumnState, array: &Int64Array, missing: usize) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value = array.value(index);
            text.clear();
            let _ = write!(text, "{value}");
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Integer(i128::from(value))),
                None,
            );
        }
    }
}

fn observe_uint64_array(state: &mut ColumnState, array: &UInt64Array, missing: usize) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value = array.value(index);
            text.clear();
            let _ = write!(text, "{value}");
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Integer(i128::from(value))),
                None,
            );
        }
    }
}

fn observe_small_int_array<T>(state: &mut ColumnState, array: &PrimitiveArray<T>, missing: usize)
where
    T: arrow::datatypes::ArrowPrimitiveType,
    T::Native: Into<f64> + std::fmt::Display,
{
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value = array.value(index);
            text.clear();
            let _ = write!(text, "{value}");
            state.observe_preclassified_typed(&text, Some(ParsedNumber::Float(value.into())), None);
        }
    }
}

/// The CSV decoder must never cast a typed value to text.
pub(crate) fn observe_utf8_array(
    state: &mut ColumnState,
    array: &dyn Array,
    missing: usize,
) -> Result<(), DataProfilerError> {
    let strings = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DataProfilerError::MetricsCalculationError {
            message: format!(
                "Internal error: Arrow CSV profiler expected a Utf8 array, got {}",
                array.data_type()
            ),
        })?;
    observe_string_array(state, strings, missing, None);
    Ok(())
}

fn observe_string_array<O: OffsetSizeTrait>(
    state: &mut ColumnState,
    array: &GenericStringArray<O>,
    missing: usize,
    non_text: Option<&[bool]>,
) {
    state.record_preclassified_nulls(array.logical_null_count(), missing);
    for index in 0..array.len() {
        if !array.is_null(index) {
            if non_text.is_some_and(|flags| flags[index]) {
                state.observe_preclassified_present_non_text(array.value(index));
            } else {
                state.observe_preclassified_present(array.value(index));
            }
        }
    }
}

fn observe_boolean_array(state: &mut ColumnState, array: &BooleanArray, missing: usize) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    for index in 0..array.len() {
        if !array.is_null(index) {
            let value_str = if array.value(index) { "True" } else { "False" };
            state.observe_preclassified_typed(value_str, None, None);
        }
    }
}

fn observe_date32_array(
    state: &mut ColumnState,
    array: &Date32Array,
    missing: usize,
) -> Result<(), DataProfilerError> {
    let formatter = ArrayFormatter::try_new(array, &Default::default())?;
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let days = array.value(index);
            text.clear();
            write!(text, "{}", formatter.value(index))
                .map_err(DataProfilerError::arrow_error_from)?;
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Float(f64::from(days))),
                None,
            );
        }
    }
    Ok(())
}

fn observe_date64_array(
    state: &mut ColumnState,
    array: &Date64Array,
    missing: usize,
) -> Result<(), DataProfilerError> {
    let formatter = ArrayFormatter::try_new(array, &Default::default())?;
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let millis = array.value(index);
            text.clear();
            write!(text, "{}", formatter.value(index))
                .map_err(DataProfilerError::arrow_error_from)?;
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Float(millis as f64)),
                None,
            );
        }
    }
    Ok(())
}

fn observe_timestamp_primitive<T: arrow::datatypes::ArrowTimestampType>(
    state: &mut ColumnState,
    array: &PrimitiveArray<T>,
    formatter: &ArrayFormatter<'_>,
    missing: usize,
) -> Result<(), DataProfilerError> {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let ts_value = array.value(index);
            text.clear();
            write!(text, "{}", formatter.value(index))
                .map_err(DataProfilerError::arrow_error_from)?;
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Float(ts_value as f64)),
                None,
            );
        }
    }
    Ok(())
}

fn observe_timestamp_array(
    state: &mut ColumnState,
    array: &dyn Array,
    missing: usize,
) -> Result<(), DataProfilerError> {
    let formatter = ArrayFormatter::try_new(array, &Default::default())?;

    if let Some(ts_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampNanosecondType>>()
    {
        observe_timestamp_primitive(state, ts_array, &formatter, missing)?;
    } else if let Some(ts_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampMicrosecondType>>()
    {
        observe_timestamp_primitive(state, ts_array, &formatter, missing)?;
    } else if let Some(ts_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampMillisecondType>>()
    {
        observe_timestamp_primitive(state, ts_array, &formatter, missing)?;
    } else if let Some(ts_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampSecondType>>()
    {
        observe_timestamp_primitive(state, ts_array, &formatter, missing)?;
    }

    Ok(())
}

/// Distinct values are counted by their bytes, keyed by Arrow's hex
/// rendering: the key `FixedSizeBinary` already gets through the generic
/// fallback, so every binary layout counts the same data the same way. The
/// key used to be the byte length, so 500 distinct 16-byte tokens counted
/// as one value and the column was reported as constant.
///
/// No text lengths are taken here; see `ColumnState::finish_profile_with`.
fn observe_binary_array<O: OffsetSizeTrait>(
    state: &mut ColumnState,
    array: &GenericBinaryArray<O>,
    missing: usize,
) -> Result<(), DataProfilerError> {
    let formatter = ArrayFormatter::try_new(array, &Default::default()).map_err(|error| {
        DataProfilerError::arrow_with_source(
            format!("no hex rendering for {} column: {error}", array.data_type()),
            error,
        )
    })?;
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    // One buffer for every key and placeholder: the estimator keeps a
    // fingerprint, not the text, so a large blob's rendering only has to exist
    // while it is hashed.
    let mut key = String::new();
    let mut placeholder = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let len = array.value(index).len();
            key.clear();
            write!(key, "{}", formatter.value(index))
                .map_err(DataProfilerError::arrow_error_from)?;
            placeholder.clear();
            let _ = write!(placeholder, "<binary:{len} bytes>");
            state.observe_preclassified_binary(&key, &placeholder);
        }
    }
    Ok(())
}

/// Every width is read the same way. `decimal32` and `decimal64` used to
/// reach the generic text formatter, so a scale-0 column typed as an
/// integer and 17 digits read as the float they might be, where the same
/// values as a `decimal128` are a float column held exactly (#1157).
fn observe_decimal_array<T: arrow::datatypes::DecimalType>(
    state: &mut ColumnState,
    array: &PrimitiveArray<T>,
    missing: usize,
) -> Result<(), DataProfilerError> {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    for index in 0..array.len() {
        if !array.is_null(index) {
            let rendered = array.value_as_string(index);
            // Every decimal Arrow stores is finite in f64: `decimal256` holds at
            // most 76 digits, far inside the f64 range.
            let number = ParsedNumber::parse_decimal(&rendered).ok_or_else(|| {
                DataProfilerError::MetricsCalculationError {
                    message: format!("decimal value {rendered:?} did not parse as a number"),
                }
            })?;
            state.observe_preclassified_typed(&rendered, Some(number), None);
        }
    }
    Ok(())
}

fn observe_duration_primitive<T: arrow::datatypes::ArrowPrimitiveType<Native = i64>>(
    state: &mut ColumnState,
    array: &PrimitiveArray<T>,
    suffix: &str,
    missing: usize,
) {
    state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
    let mut text = String::new();
    for index in 0..array.len() {
        if !array.is_null(index) {
            let dur_value = array.value(index);
            text.clear();
            let _ = write!(text, "dur:{dur_value}{suffix}");
            state.observe_preclassified_typed(
                &text,
                Some(ParsedNumber::Integer(i128::from(dur_value))),
                None,
            );
        }
    }
}

fn observe_duration_array(state: &mut ColumnState, array: &dyn Array, missing: usize) {
    if let Some(dur_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationNanosecondType>>()
    {
        observe_duration_primitive(state, dur_array, "ns", missing);
    } else if let Some(dur_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationMicrosecondType>>()
    {
        observe_duration_primitive(state, dur_array, "us", missing);
    } else if let Some(dur_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationMillisecondType>>()
    {
        observe_duration_primitive(state, dur_array, "ms", missing);
    } else if let Some(dur_array) = array
        .as_any()
        .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationSecondType>>()
    {
        observe_duration_primitive(state, dur_array, "s", missing);
    }
}

/// Nulls are the logical ones: a union has no validity buffer, so `is_null` is
/// false for its child nulls, and a row counted as null was profiled as a value
/// too (a uniqueness ratio of 2.0, an average length above the maximum).
fn observe_generic_array(
    state: &mut ColumnState,
    array: &dyn Array,
    missing: usize,
) -> Result<(), DataProfilerError> {
    match ArrayFormatter::try_new(array, &Default::default()) {
        Ok(formatter) => {
            state.record_preclassified_counts(array.len(), array.logical_null_count(), missing);
            let nulls = array.logical_nulls();
            let mut text = String::new();
            for index in 0..array.len() {
                if nulls.as_ref().is_none_or(|nulls| nulls.is_valid(index)) {
                    text.clear();
                    write!(text, "{}", formatter.value(index))
                        .map_err(DataProfilerError::arrow_error_from)?;
                    state.observe_preclassified_typed(&text, None, None);
                }
            }
            Ok(())
        }
        // A fabricated `<type:value_N>` per row used to stand in here. It
        // made every row distinct, so a column dataprof could not read at
        // all reported full cardinality and a uniqueness ratio of 1.0 — a
        // decode failure turned into a plausible number, which is the worst
        // bug class for a profiler.
        Err(error) => Err(DataProfilerError::arrow_with_source(
            format!(
                "no text rendering for {} column: {error}",
                array.data_type()
            ),
            error,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Float32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType as ArrowDataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use dataprof_core::ColumnStats;
    use std::sync::Arc;

    /// A column a later batch leaves out would count fewer rows than the source.
    #[test]
    fn a_batch_without_a_column_of_the_first_is_refused() {
        let ids = || Arc::new(Int64Array::from(vec![1, 2])) as arrow::array::ArrayRef;
        for threads in [1, 3] {
            let options = AnalysisOptions::default().with_threads(Some(threads));
            let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
            analyzer
                .process_batch(&RecordBatch::try_from_iter([("a", ids()), ("b", ids())]).unwrap())
                .unwrap();
            let error = analyzer
                .process_batch(&RecordBatch::try_from_iter([("a", ids())]).unwrap())
                .unwrap_err();
            assert!(error.to_string().contains("no column \"b\""), "{error}");
        }
    }

    /// The analyzer uses the threads the options allow, and one is serial.
    #[test]
    fn the_thread_limit_reaches_the_analyzer() {
        for (threads, parallel) in [(1, false), (3, true)] {
            let options = AnalysisOptions::default().with_threads(Some(threads));
            let analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
            assert_eq!(analyzer.threads, threads);
            assert_eq!(analyzer.is_parallel(), parallel);
        }
        let none = AnalysisOptions::default().with_threads(Some(0));
        let batch = RecordBatch::try_from_iter([(
            "a",
            Arc::new(Int64Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let error = RecordBatchAnalyzer::new()
            .with_analysis_options(&none)
            .process_batch(&batch)
            .unwrap_err()
            .to_string();
        assert!(error.contains("threads must be at least 1"), "{error}");
    }

    /// A typed column measures the text its samples hold, so an identifier
    /// hint reports lengths on it as on a string column (#1594). Each case is
    /// the column and the rendered lengths of its two present values.
    #[test]
    fn typed_columns_measure_the_text_their_samples_hold() {
        use arrow::array::{
            ArrayRef, BooleanArray, Date32Array, Date64Array, Decimal128Array, DurationSecondArray,
            TimestampSecondArray,
        };

        let decimal = Decimal128Array::from(vec![Some(150), None, Some(-1225)])
            .with_precision_and_scale(10, 2)
            .expect("valid decimal");
        let cases: Vec<(&str, ArrayRef, [usize; 2])> = vec![
            (
                "float64",
                Arc::new(Float64Array::from(vec![Some(1.0), None, Some(12.5)])),
                [3, 4],
            ),
            (
                "float32",
                Arc::new(Float32Array::from(vec![Some(1.0), None, Some(12.5)])),
                [3, 4],
            ),
            (
                "boolean",
                Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
                [4, 5],
            ),
            ("decimal128", Arc::new(decimal), [4, 6]),
            (
                "date32",
                Arc::new(Date32Array::from(vec![Some(19_727), None, Some(20_088)])),
                [10, 10],
            ),
            (
                "date64",
                Arc::new(Date64Array::from(vec![Some(0), None, Some(86_400_000)])),
                [19, 19],
            ),
            (
                "timestamp",
                Arc::new(TimestampSecondArray::from(vec![Some(0), None, Some(1)])),
                [19, 19],
            ),
            (
                "duration",
                Arc::new(DurationSecondArray::from(vec![Some(5), None, Some(12_345)])),
                [6, 10],
            ),
        ];
        let wrong: Vec<String> = cases
            .into_iter()
            .filter_map(|(name, array, [shortest, longest])| {
                let mut analyzer = ColumnAnalyzer::new(array.data_type());
                analyzer.process_array(array.as_ref()).expect("processes");
                let lengths = analyzer.state.text_length_stats();
                let got = (lengths.min_length, lengths.max_length, lengths.avg_length);
                let want = (shortest, longest, (shortest + longest) as f64 / 2.0);
                (got != want).then(|| format!("{name}: {got:?} != {want:?}"))
            })
            .collect();
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The two interval units pyarrow cannot build, so the Python twin cannot
    /// compare them with `str(type)`; the names are Arrow C++'s. Every other
    /// arm is checked against pyarrow itself in
    /// `python/tests/test_column_native_type.py`.
    #[test]
    fn interval_units_pyarrow_cannot_build_are_named_as_arrow_cpp_names_them() {
        use arrow::datatypes::IntervalUnit;

        for (unit, name) in [
            (IntervalUnit::YearMonth, "month_interval"),
            (IntervalUnit::DayTime, "day_time_interval"),
            (IntervalUnit::MonthDayNano, "month_day_nano_interval"),
        ] {
            let field = Field::new("v", ArrowDataType::Interval(unit), true);
            assert_eq!(arrow_type_name(&field), name);
        }
    }

    /// A field that declares an extension type is named as the extension, at
    /// the top level and as a child, not as the storage type it sits on.
    #[test]
    fn an_extension_field_is_named_as_its_extension() {
        let uuid = |name: &str| {
            Field::new(name, ArrowDataType::FixedSizeBinary(16), true).with_metadata(
                std::collections::HashMap::from([(
                    "ARROW:extension:name".to_string(),
                    "arrow.uuid".to_string(),
                )]),
            )
        };
        assert_eq!(arrow_type_name(&uuid("u")), "extension<arrow.uuid>");
        let list = Field::new("l", ArrowDataType::List(Arc::new(uuid("item"))), true);
        assert_eq!(arrow_type_name(&list), "list<item: extension<arrow.uuid>>");
        let plain = Field::new("p", ArrowDataType::FixedSizeBinary(16), true);
        assert_eq!(arrow_type_name(&plain), "fixed_size_binary[16]");
    }

    /// The declaration is taken from the schema the analyzer is seeded with,
    /// before `logical_arrow_type` strips the encoding, and a caller whose
    /// schema is not the source's can replace it.
    #[test]
    fn the_declared_type_is_the_field_as_given_and_can_be_replaced() {
        let values: DictionaryArray<arrow::datatypes::Int8Type> =
            vec!["a", "b"].into_iter().collect();
        let field = Field::new("v", values.data_type().clone(), true).with_dict_is_ordered(true);
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let declared = |analyzer: &RecordBatchAnalyzer| {
            analyzer.to_profiles(false, false, None)[0]
                .native_type
                .clone()
        };
        assert_eq!(
            declared(&analyzer),
            Some(NativeType::new(
                NativeType::ARROW,
                "dictionary<values=string, indices=int8, ordered=1>"
            ))
        );

        analyzer.set_native_type("v", Some(NativeType::new(NativeType::PANDAS, "category")));
        assert_eq!(
            declared(&analyzer),
            Some(NativeType::new(NativeType::PANDAS, "category"))
        );
        analyzer.set_native_type("v", None);
        assert_eq!(declared(&analyzer), None);
        // An analyzer built on its own has no schema to read a declaration from.
        let alone = ColumnAnalyzer::new(&ArrowDataType::Int64).to_column_profile(
            "v".into(),
            false,
            false,
            None,
            &SemanticHints::default(),
        );
        assert_eq!(alone.native_type, None);
    }

    #[test]
    fn container_markers_preserve_arrow_columns_and_record_signatures_across_batches() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, true),
            Field::new("payload", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(7),
                    Some(7),
                    Some(7),
                    Some(7),
                    None,
                    None,
                ])),
                Arc::new(StringArray::from(vec![
                    Some(r#"{"x":1}"#),
                    Some(r#"{"x":1}"#),
                    Some(r#"{"x":1}"#),
                    Some(r#"{"x":1}"#),
                    None,
                    None,
                ])),
            ],
        )
        .unwrap();
        let markers = [true, false, true, false, false, false];
        let mut marked = RecordBatchAnalyzer::new();
        for (offset, length) in [(0, 1), (1, 3), (4, 2)] {
            marked
                .process_batch_with_container_markers(
                    &batch.slice(offset, length),
                    &[None, Some(&markers[offset..offset + length])],
                )
                .unwrap();
        }
        let rows = marked.row_duplicate_summary().unwrap();
        assert_eq!(rows.rows_checked, 6);
        assert_eq!(rows.duplicate_rows, 3);
        assert!(!rows.approximate);
        let completeness = marked.row_completeness_summary().unwrap();
        assert_eq!(completeness.complete_rows, 4);
        assert_eq!(completeness.rows_checked, 6);

        let mut plain = RecordBatchAnalyzer::new();
        plain.process_batch(&batch).unwrap();
        assert_eq!(plain.row_duplicate_summary().unwrap().duplicate_rows, 4);
        let marked_profiles = marked.to_profiles(false, false, None);
        let mut plain_profiles = plain.to_profiles(false, false, None);
        assert!(marked_profiles[1].fingerprint.is_none());
        assert!(plain_profiles[1].fingerprint.take().is_some());
        assert_eq!(
            serde_json::to_value(marked_profiles).unwrap(),
            serde_json::to_value(plain_profiles).unwrap(),
            "container markers change only the payload fingerprint"
        );

        // Seed the record path's signature, then feed the Arrow rows into the
        // same tracker: the marked first row must match that existing record.
        // A second marker column could separate scalar/container values but
        // would give their signatures a different encoding across input paths.
        let mut signature = RowSignature::default();
        signature.push_field("7");
        signature.push_container_field(r#"{"x":1}"#);
        let mut tracker = RowUniquenessTracker::default();
        tracker.observe(signature.finish());
        observe_batch_rows(
            &mut tracker,
            &mut RowCompletenessTracker::default(),
            &mut RowCompletenessTracker::default(),
            &batch,
            batch.columns(),
            &[None, Some(&markers)],
            &[],
        )
        .unwrap();
        assert_eq!(tracker.duplicate_rows(), 4);
    }

    #[test]
    fn invalid_container_markers_fail_before_mutating_the_analyzer() {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", ArrowDataType::Int64, false),
                Field::new("payload", ArrowDataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(StringArray::from(vec!["{}", "{}"])),
            ],
        )
        .unwrap();
        let markers = [true, false];
        let invalid: [&[Option<&[bool]>]; 3] = [
            &[Some(&markers)],
            &[None, Some(&markers[..1])],
            &[Some(&markers), None],
        ];
        let mut analyzer = RecordBatchAnalyzer::new();
        for markers in invalid {
            assert!(
                analyzer
                    .process_batch_with_container_markers(&batch, markers)
                    .is_err()
            );
            assert_eq!(analyzer.total_rows(), 0);
            assert!(analyzer.row_duplicate_summary().is_none());
            assert!(analyzer.to_profiles(false, false, None).is_empty());
        }
        analyzer
            .process_batch_with_container_markers(&batch, &[None, Some(&markers)])
            .unwrap();
        assert_eq!(analyzer.row_duplicate_summary().unwrap().duplicate_rows, 0);
    }

    #[test]
    fn named_time_zones_are_resolved_with_their_dst_rules() {
        // A timestamp column whose zone is a *name* rather than an offset used
        // to fail the whole report: `ArrayFormatter::try_new` returned "Invalid
        // timezone \"Europe/Rome\": only offset based timezones supported
        // without chrono-tz feature", and the error propagated out of
        // `process_batch`. `UTC` is the spelling pyarrow, pandas and polars all
        // produce by default, so this hit ordinary inputs rather than exotic
        // ones.
        //
        // The two instants straddle a DST boundary on purpose. Rome is +01:00
        // in January and +02:00 in June, so the rendered wall-clock times are
        // 13:00 and 14:00 for instants one hour apart in absolute terms. That
        // is what makes this a test of the fix rather than of the symptom: a
        // "fix" that resolved the zone to one fixed offset would stop raising
        // and start reporting a wrong hour for half the year, and would fail
        // here on exactly one of the two values.
        let array = TimestampMicrosecondArray::from(vec![
            // 2021-01-15T12:00:00Z -> 13:00 CET  (+01:00)
            1_610_712_000_000_000,
            // 2021-06-15T12:00:00Z -> 14:00 CEST (+02:00)
            1_623_758_400_000_000,
        ])
        .with_timezone("Europe/Rome");

        let schema = Arc::new(Schema::new(vec![Field::new(
            "seen_at",
            array.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(array)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer
            .process_batch(&batch)
            .expect("a named time zone must not fail the report");

        let samples = analyzer.create_sample_columns();
        let seen_at = samples.get("seen_at").expect("column must be sampled");

        assert!(
            seen_at
                .iter()
                .any(|value| value.contains("2021-01-15T13:00:00")),
            "January value should render at +01:00 (CET), got {seen_at:?}"
        );
        assert!(
            seen_at
                .iter()
                .any(|value| value.contains("2021-06-15T14:00:00")),
            "June value should render at +02:00 (CEST), got {seen_at:?}"
        );

        let profile = analyzer
            .to_profiles(false, false, None)
            .into_iter()
            .find(|p| p.name == "seen_at")
            .unwrap();
        assert_eq!(profile.total_count, 2);
        assert_eq!(profile.null_count, 0);
    }

    #[test]
    fn exact_sets_past_the_budget_spill_the_largest_first() {
        // Two unique columns of 100,000 values (~1.2 MB of fingerprints each,
        // as much again for the row tracker) and a two-value one, in two
        // batches. At 2 MB both unique sets spill, and the row tracker fits.
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("code", ArrowDataType::Utf8, false),
            Field::new("flag", ArrowDataType::Utf8, false),
        ]));
        let batch = |rows: std::ops::Range<i64>| {
            let ids = Int64Array::from(rows.clone().collect::<Vec<_>>());
            let codes = StringArray::from(
                rows.clone()
                    .map(|row| format!("c{row}"))
                    .collect::<Vec<_>>(),
            );
            let flags = StringArray::from(
                rows.map(|row| if row % 2 == 0 { "yes" } else { "no" })
                    .collect::<Vec<_>>(),
            );
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(ids), Arc::new(codes), Arc::new(flags)],
            )
            .unwrap()
        };
        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.exact_sets_budget = 2 * 1024 * 1024;
        analyzer.process_batch(&batch(0..50_000)).unwrap();
        analyzer.process_batch(&batch(50_000..100_000)).unwrap();

        let profiles = analyzer.to_profiles(false, false, None);
        let column = |name: &str| {
            profiles
                .iter()
                .find(|profile| profile.name == name)
                .unwrap()
        };
        assert_eq!(column("id").unique_count_is_approximate, Some(true));
        assert_eq!(column("code").unique_count_is_approximate, Some(true));
        assert_eq!(column("flag").unique_count_is_approximate, Some(false));
        assert_eq!(column("flag").unique_count, Some(2));
        let rows = analyzer.row_duplicate_summary().unwrap();
        assert!(!rows.approximate, "the row tracker spills last");
        assert_eq!(rows.duplicate_rows, 0);

        // The default budget leaves every count exact.
        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch(0..100_000)).unwrap();
        let profiles = analyzer.to_profiles(false, false, None);
        assert!(
            profiles
                .iter()
                .all(|profile| profile.unique_count_is_approximate == Some(false))
        );
    }

    #[test]
    fn float32_column_profiles_like_its_float64_promotion() {
        // 1.23495f32 is 1.2349499464035034 as f64, but its shortest text is
        // "1.23495": median and mode used to come from that text and round to
        // 1.235 while min, max and mean said 1.2349 (#1041).
        let values = [1.23495f32, 1.23495, 1.23495, 1.23495, -1.23495, 0.1, 3.0];
        let profile = |data_type: ArrowDataType, column: Arc<dyn arrow::array::Array>| {
            let schema = Arc::new(Schema::new(vec![Field::new("v", data_type, true)]));
            let batch = RecordBatch::try_new(schema, vec![column]).unwrap();
            let mut analyzer = RecordBatchAnalyzer::new();
            analyzer.process_batch(&batch).unwrap();
            // The declared type is provenance and names the width (#906).
            let mut profiles = analyzer.to_profiles(false, false, None);
            for profile in &mut profiles {
                profile.native_type = None;
            }
            serde_json::to_value(profiles).unwrap()
        };
        let narrow = profile(
            ArrowDataType::Float32,
            Arc::new(Float32Array::from(values.to_vec())),
        );
        let promoted = profile(
            ArrowDataType::Float64,
            Arc::new(Float64Array::from(
                values.iter().map(|&v| v as f64).collect::<Vec<_>>(),
            )),
        );
        assert_eq!(narrow, promoted);

        let constant = profile(
            ArrowDataType::Float32,
            Arc::new(Float32Array::from(vec![1.23495f32; 4])),
        );
        let stats = &constant[0]["stats"];
        assert_eq!(stats["median"], stats["min"], "{stats}");
        assert_eq!(stats["mode"], stats["max"], "{stats}");
    }

    #[test]
    fn test_nulls_are_excluded_from_numeric_stats() {
        // A null slot still holds a physical value in its buffer -- 0.0 here.
        // Folding that into the statistics silently corrupts min, mean and
        // uniqueness for every nullable numeric column.
        let schema = Arc::new(Schema::new(vec![
            Field::new("score", ArrowDataType::Float64, true),
            Field::new("rank", ArrowDataType::Int64, true),
        ]));

        let scores = Float64Array::from(vec![Some(100.0), None, Some(1.0), None, Some(2.0)]);
        let ranks = Int64Array::from(vec![Some(7), None, Some(9), Some(8), None]);

        let batch = RecordBatch::try_new(schema, vec![Arc::new(scores), Arc::new(ranks)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let profiles = analyzer.to_profiles(false, false, None);

        let score_col = profiles.iter().find(|p| p.name == "score").unwrap();
        assert_eq!(score_col.null_count, 2);
        assert_eq!(score_col.unique_count, Some(3));
        match &score_col.stats {
            ColumnStats::Numeric(stats) => {
                assert!((stats.min - 1.0).abs() < 1e-9, "min was {}", stats.min);
                assert!((stats.max - 100.0).abs() < 1e-9, "max was {}", stats.max);
                // (100 + 1 + 2) / 3, not (100 + 0 + 1 + 0 + 2) / 5
                assert!(
                    (stats.mean - 34.333_333).abs() < 1e-5,
                    "mean was {}",
                    stats.mean
                );
            }
            _ => panic!("Expected Numeric stats for score column"),
        }

        let rank_col = profiles.iter().find(|p| p.name == "rank").unwrap();
        assert_eq!(rank_col.null_count, 2);
        match &rank_col.stats {
            ColumnStats::Numeric(stats) => {
                assert!((stats.min - 7.0).abs() < 1e-9, "min was {}", stats.min);
                // (7 + 9 + 8) / 3, not (7 + 0 + 9 + 8 + 0) / 5
                assert!((stats.mean - 8.0).abs() < 1e-9, "mean was {}", stats.mean);
            }
            _ => panic!("Expected Numeric stats for rank column"),
        }
    }

    #[test]
    fn test_non_finite_floats_do_not_corrupt_numeric_stats() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            ArrowDataType::Float64,
            true,
        )]));
        let values =
            Float64Array::from(vec![1.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 3.25]);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let profiles = analyzer.to_profiles(false, false, None);
        let column = profiles.iter().find(|p| p.name == "value").unwrap();

        // NaN follows the textual/ad-hoc null-like contract. Infinities are
        // present values, but are invalid for finite numeric statistics.
        assert_eq!(column.total_count, 5);
        assert_eq!(column.null_count, 1);
        assert_eq!(column.unique_count, Some(4));
        assert_eq!(column.invalid_count, Some(2));
        match &column.stats {
            ColumnStats::Numeric(stats) => {
                assert!((stats.min - 1.5).abs() < 1e-9);
                assert!((stats.max - 3.25).abs() < 1e-9);
                assert!((stats.mean - 2.375).abs() < 1e-9);
                assert!(stats.std_dev.unwrap().is_finite());
                assert!(stats.std_dev.unwrap() > 0.0);
            }
            _ => panic!("Expected Numeric stats for value column"),
        }
    }

    #[test]
    fn test_duplicate_field_names_rejected_before_merge() {
        // Two fields named "x" would otherwise collapse into one analyzer,
        // dropping a column and inflating the survivor's counts. Reject up front.
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", ArrowDataType::Int64, true),
            Field::new("x", ArrowDataType::Int64, true),
            Field::new("y", ArrowDataType::Int64, true),
        ]));
        let a = Int64Array::from(vec![1, 3]);
        let b = Int64Array::from(vec![2, 4]);
        let c = Int64Array::from(vec![5, 6]);
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(a), Arc::new(b), Arc::new(c)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        let err = analyzer
            .process_batch(&batch)
            .expect_err("duplicate field names must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("'x'"), "names the offender: {msg}");
        assert!(
            msg.contains("Arrow/Parquet schema"),
            "names the source: {msg}"
        );
    }

    #[test]
    fn column_fingerprint_arrow_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("typed", ArrowDataType::Int64, true),
            Field::new("text", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(StringArray::from(vec![None, Some("1.0")])),
            ],
        )
        .unwrap();
        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let profiles = analyzer.to_profiles(true, true, None);
        for profile in profiles {
            assert_eq!(
                profile.fingerprint.as_deref(),
                Some("481db9fedb03926f0426b11cbf2ec0be"),
                "{}",
                profile.name
            );
        }
    }

    #[test]
    fn test_all_null_column_profiles_as_all_nulls() {
        // A NullArray has no validity buffer: physically null_count() is 0 and
        // is_null() is false everywhere. Profiled naively, an all-null column
        // reports zero nulls and one fabricated unique value.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "all_null",
            ArrowDataType::Null,
            true,
        )]));
        let nulls = arrow::array::NullArray::new(5);
        let batch = RecordBatch::try_new(schema, vec![Arc::new(nulls)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let profiles = analyzer.to_profiles(false, false, None);

        let col = profiles.iter().find(|p| p.name == "all_null").unwrap();
        assert_eq!(col.total_count, 5);
        assert_eq!(col.null_count, 5);
        assert_eq!(col.unique_count, Some(0));
    }

    #[test]
    fn test_profiles_preserve_record_batch_column_order() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("num", ArrowDataType::Float64, false),
            Field::new("cat", ArrowDataType::Utf8, false),
            Field::new("when", ArrowDataType::Date32, false),
            Field::new("big", ArrowDataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![1.5])),
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(Date32Array::from(vec![19_723])),
                Arc::new(Int64Array::from(vec![1_i64 << 40])),
            ],
        )
        .unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();

        let names: Vec<_> = analyzer
            .to_profiles(false, false, None)
            .into_iter()
            .map(|profile| profile.name)
            .collect();
        assert_eq!(names, ["num", "cat", "when", "big"]);
    }

    #[test]
    fn test_record_batch_analyzer_numeric_stats() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("score", ArrowDataType::Float64, false),
            Field::new("rank", ArrowDataType::Int64, false),
            Field::new("label", ArrowDataType::Utf8, false),
        ]));

        let scores = Float64Array::from(vec![10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0]);
        let ranks = Int64Array::from(vec![1, 2, 3, 4, 5, 6, 7, 8]);
        let labels = StringArray::from(vec!["a", "b", "c", "d", "e", "f", "g", "h"]);

        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(scores), Arc::new(ranks), Arc::new(labels)],
        )
        .unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();

        let profiles = analyzer.to_profiles(false, false, None);
        assert_eq!(profiles.len(), 3);

        let score_col = profiles
            .iter()
            .find(|profile| profile.name == "score")
            .unwrap();
        match &score_col.stats {
            ColumnStats::Numeric(stats) => {
                assert!((stats.min - 10.0).abs() < 0.01);
                assert!((stats.max - 80.0).abs() < 0.01);
                assert!((stats.mean - 45.0).abs() < 0.01);
                assert!(stats.std_dev.unwrap() > 0.0);
                assert!(stats.median.is_some());
                assert!(stats.skewness.is_some());
                assert!(stats.kurtosis.is_some());
                assert!(stats.coefficient_of_variation.is_some());
                assert!(stats.skewness.unwrap().abs() < 0.5);
            }
            _ => panic!("Expected Numeric stats for score column"),
        }

        let rank_col = profiles
            .iter()
            .find(|profile| profile.name == "rank")
            .unwrap();
        match &rank_col.stats {
            ColumnStats::Numeric(stats) => {
                assert!(stats.skewness.is_some(), "rank should have skewness");
                assert!(stats.kurtosis.is_some(), "rank should have kurtosis");
            }
            _ => panic!("Expected Numeric stats for rank column"),
        }

        let label_col = profiles
            .iter()
            .find(|profile| profile.name == "label")
            .unwrap();
        match &label_col.stats {
            ColumnStats::Text(..) => {}
            _ => panic!("Expected Text stats for label column"),
        }
    }

    fn unique_count_for_distinct_ints(distinct: i64) -> usize {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let ids = Int64Array::from((0..distinct).collect::<Vec<_>>());
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ids)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let profiles = analyzer.to_profiles(false, false, None);
        profiles
            .iter()
            .find(|p| p.name == "id")
            .unwrap()
            .unique_count
            .unwrap()
    }

    #[test]
    fn test_unique_count_is_not_capped_at_1000() {
        // Regression for the columnar hard cap: a high-cardinality column used to
        // report exactly 1,000 distinct values, corrupting quality scores. Small
        // columns must stay exact; large ones must estimate near the truth and
        // never freeze at the old cap.
        assert_eq!(unique_count_for_distinct_ints(999), 999);
        assert_eq!(unique_count_for_distinct_ints(1_000), 1_000);
        assert_eq!(unique_count_for_distinct_ints(1_001), 1_001);
        assert_eq!(unique_count_for_distinct_ints(10_000), 10_000);

        let large = unique_count_for_distinct_ints(100_000);
        assert_ne!(large, 1_000, "must not expose the old hard cap as exact");
        let error = (large as f64 - 100_000.0).abs() / 100_000.0;
        assert!(error < 0.05, "100k distinct estimated as {large}");
    }

    /// Profile one column through `RecordBatchAnalyzer` and return everything
    /// the profile says about it, but its declared type: that is provenance,
    /// and differs between encodings by definition (#906).
    fn observable(array: ArrayRef) -> String {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "c",
            array.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let mut profile = analyzer.to_profiles(false, false, None).remove(0);
        profile.native_type = None;
        format!("{profile:?}")
    }

    /// Run-end encoding never survives a Parquet round trip, so the file-level
    /// parity suite cannot reach it. It arrives through `RecordBatchAnalyzer`
    /// directly instead — the entry point the Python Arrow import path feeds —
    /// which is why the encoding is stripped and why that has to be tested
    /// here rather than left as an unverified arm.
    #[test]
    fn run_end_encoding_profiles_as_the_plain_column_does() {
        use arrow::array::builder::PrimitiveRunBuilder;
        use arrow::datatypes::{Float64Type, Int32Type};

        // A *numeric* value type on purpose. A run-end encoded string column
        // reaches the same answer through the text fallback whether or not the
        // encoding is stripped, so it would not discriminate this arm. A
        // numeric one does: without the cast the values never reach
        // `process_int64_array`, so the exact aggregates behind min, max and
        // mean are never accumulated.
        //
        // Runs, not distinct values: run-end encoding compresses repetition, so
        // a column with none of it would not exercise the cast either.
        // A run of NaN on purpose. The native float arm counts NaN as null,
        // matching every textual path; the generic formatter renders it as the
        // string "NaN" and the null count never moves. That divergence is what
        // makes this arm load-bearing — a run of ordinary integers reaches the
        // same published profile through either path and would not
        // discriminate it.
        //
        // Runs, not distinct values: run-end encoding compresses repetition, so
        // a column with none of it would not exercise the cast either.
        let values: Vec<f64> = (0..60)
            .map(|i| if i < 30 { 7.0 } else { f64::NAN })
            .collect();

        let mut run_builder = PrimitiveRunBuilder::<Int32Type, Float64Type>::new();
        for value in &values {
            run_builder.append_value(*value);
        }
        let encoded: ArrayRef = Arc::new(run_builder.finish());
        assert!(
            matches!(encoded.data_type(), ArrowDataType::RunEndEncoded(_, _)),
            "the builder stopped producing run-end encoding"
        );

        let plain: ArrayRef = Arc::new(Float64Array::from(values));
        assert_eq!(
            observable(encoded),
            observable(plain),
            "a run-end encoded column profiled differently from the plain one"
        );
    }

    /// List views never survive a Parquet round trip either, so the file-level
    /// nested suite cannot reach them. A view is a layout of the same lists, so
    /// it profiles as the list does: counted, and not analyzed (#637).
    #[test]
    fn list_views_profile_as_the_nested_list_they_hold() {
        use arrow::array::{Int32Array, LargeListViewArray, ListArray, ListViewArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};

        let item = Arc::new(Field::new("item", ArrowDataType::Int32, true));
        let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let nulls = Some(NullBuffer::from(vec![true, false, true]));

        let list: ArrayRef = Arc::new(ListArray::new(
            Arc::clone(&item),
            OffsetBuffer::from_lengths([2, 0, 1]),
            Arc::clone(&values),
            nulls.clone(),
        ));
        let view: ArrayRef = Arc::new(ListViewArray::new(
            Arc::clone(&item),
            ScalarBuffer::from(vec![0i32, 2, 2]),
            ScalarBuffer::from(vec![2i32, 0, 1]),
            Arc::clone(&values),
            nulls.clone(),
        ));
        let large_view: ArrayRef = Arc::new(LargeListViewArray::new(
            item,
            ScalarBuffer::from(vec![0i64, 2, 2]),
            ScalarBuffer::from(vec![2i64, 0, 1]),
            values,
            nulls,
        ));

        let expected = observable(list);
        assert!(
            expected.contains(
                "data_type: Nested, null_count: 1, total_count: 3, fingerprint: None, unique_count: None"
            ),
            "{expected}"
        );
        assert_eq!(observable(view), expected);
        assert_eq!(observable(large_view), expected);
    }

    #[test]
    fn a_dictionary_key_to_a_null_value_signs_like_a_null_key() {
        // #767 review: a nested dictionary cell is null when its key is null
        // and when its key points at a null value. Both must sign as an
        // empty field, or two null cells differ and a duplicate is missed.
        use arrow::array::{DictionaryArray, Int32Array, ListBuilder, StringBuilder};

        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.values().append_value("a");
        lists.append(true);
        lists.append(false);
        let values = Arc::new(lists.finish());
        let keys = Int32Array::from(vec![None, Some(1), Some(0)]);
        let tags = DictionaryArray::try_new(keys, values).unwrap();
        let ids = Int64Array::from(vec![1, 1, 2]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("tags", tags.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(tags)]).unwrap();

        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        let rows = analyzer.row_duplicate_summary().expect("rows assessed");
        assert_eq!(rows.duplicate_rows, 1);
    }

    /// `{a: 1, b: 2}` then `{b: 2, a: 1}` after a leading `{z: 0}`, the same
    /// entries in two orders (#943).
    fn reordered_maps() -> MapArray {
        use arrow::array::{Int64Builder, MapBuilder, StringBuilder};

        let mut maps = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        for entries in [
            &[("z", 0)][..],
            &[("a", 1), ("b", 2)],
            &[("b", 2), ("a", 1)],
        ] {
            for (key, value) in entries {
                maps.keys().append_value(key);
                maps.values().append_value(*value);
            }
            maps.append(true).unwrap();
        }
        maps.finish()
    }

    fn duplicate_rows_of(value: ArrayRef) -> usize {
        let ids = Int64Array::from(vec![1; value.len()]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("m", value.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), value]).unwrap();
        let mut analyzer = RecordBatchAnalyzer::new();
        analyzer.process_batch(&batch).unwrap();
        analyzer
            .row_duplicate_summary()
            .expect("rows assessed")
            .duplicate_rows
    }

    #[test]
    fn a_sliced_map_column_sorts_the_entries_of_the_rows_it_holds() {
        // A slice starts its map offsets past zero, so the entries of the
        // rows left out stay in the entries array the sort reads.
        let maps = reordered_maps().slice(1, 2);
        assert_eq!(duplicate_rows_of(Arc::new(maps)), 1);
    }

    #[test]
    fn a_dictionary_of_maps_sorts_the_entries_of_its_values() {
        use arrow::array::{DictionaryArray, Int32Array};

        let keys = Int32Array::from(vec![1, 2]);
        let maps = DictionaryArray::try_new(keys, Arc::new(reordered_maps())).unwrap();
        assert_eq!(duplicate_rows_of(Arc::new(maps)), 1);
    }
}
