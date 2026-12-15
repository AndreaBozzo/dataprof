//! Shared utilities for analyzing Apache Arrow RecordBatches.

use arrow::array::cast::AsArray;
use arrow::array::*;
use arrow::buffer::NullBuffer;
use arrow::record_batch::RecordBatch;
use arrow::util::display::ArrayFormatter;
use dataprof_core::ingested::{CellKind, IngestedCell};
use dataprof_core::{
    AnalysisOptions, ColumnProfile, DataProfilerError, DataType, IsoQualityConfig, LexicalClass,
    Locale, NativeType, SemanticHintBinding, SemanticHints, char_len,
};
mod nulls;
use dataprof_metrics::{
    COLUMN_SAMPLE_CAPACITY, CardinalityEstimator, ColumnProfileInput, DateTimeAccumulator,
    ExactNumericAggregates, LexicalTally, NumericAccumulator, ParsedNumber, StreamReservoirSampler,
    TemporalPairTracker, TextLengths, TimelinessClockMode, TimelinessTallies, TimelinessWindow,
    build_column_profile, spill_largest_exact_sets,
};
use dataprof_metrics::{RowCompletenessSummary, RowDuplicateSummary};
use dataprof_runtime::{RowCompletenessTracker, RowSignature, RowUniquenessTracker};
pub(crate) use nulls::classify_batch;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;

const NUMERIC_SAMPLE_CAP: usize = COLUMN_SAMPLE_CAPACITY;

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
/// Every column is normalized through here once, so the dispatch in
/// [`ColumnAnalyzer::process_array`], the type in
/// `ColumnAnalyzer::infer_data_type` and the date tracking in
/// `ColumnAnalyzer::renders_values_as_encoded_bytes` all see one type. They used to
/// hold three lists that had drifted apart.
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
pub(crate) struct BatchRowTracker {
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

/// Each column's distinct-count estimator, in column order rather than the
/// map's hash order, so a tie between equal sets always spills the same one.
pub(crate) fn in_column_order<'a, A>(
    analyzers: &'a mut HashMap<String, A>,
    order: &[String],
    estimator: impl Fn(&mut A) -> &mut CardinalityEstimator,
) -> Vec<&'a mut CardinalityEstimator> {
    let mut columns: Vec<(Option<usize>, &mut CardinalityEstimator)> = analyzers
        .iter_mut()
        .map(|(name, analyzer)| {
            let position = order.iter().position(|column| column == name);
            (position, estimator(analyzer))
        })
        .collect();
    columns.sort_by_key(|(position, _)| *position);
    columns
        .into_iter()
        .map(|(_, estimator)| estimator)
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
        .map(|column| {
            let logical = logical_arrow_type(column.data_type());
            match &logical {
                ArrowDataType::Null => Ok(FieldText::Null),
                data_type if data_type.is_nested() => {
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
            value_buffer.clear();
            let is_null = matches!(field, FieldText::Null)
                || nulls.as_ref().is_some_and(|nulls| nulls.is_null(row_index));
            if is_null {
                row_signature.push_missing_field();
                row_has_missing = true;
                row_has_null = true;
                continue;
            }
            match field {
                FieldText::Null => unreachable!("handled by is_null above"),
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
                    let present = classified[column_index].is_valid(row_index);
                    row_signature.push_cell(cell, present);
                    row_has_missing |= cell.is_missing();
                    row_has_null |= !present;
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
    total_rows: usize,
    row_tracker: BatchRowTracker,
    key_tracker: dataprof_runtime::CompositeKeyTracker,
    temporal_pairs: TemporalPairTracker,
    timeliness_window: TimelinessWindow,
    timeliness_clock_mode: TimelinessClockMode,
    options: AnalysisOptions,
    /// Bytes the exact distinct sets may hold before they spill.
    exact_sets_budget: usize,
}

/// What the exact distinct sets of an Arrow-batch profile may hold before they
/// spill: 80% of 512 MB, the columnar engine's default memory limit. A fully
/// distinct column holds up to ~19 MB of fingerprints before it spills on its
/// own, so without a budget a wide table of such columns grows by that much
/// per column.
pub(crate) const DEFAULT_EXACT_SETS_BUDGET: usize = 512 * 1024 * 1024 * 80 / 100;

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
            total_rows: 0,
            row_tracker: BatchRowTracker::default(),
            key_tracker: dataprof_runtime::CompositeKeyTracker::default(),
            temporal_pairs: TemporalPairTracker::default(),
            timeliness_window,
            timeliness_clock_mode,
            options: AnalysisOptions::default(),
            exact_sets_budget: DEFAULT_EXACT_SETS_BUDGET,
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
        self.row_tracker = BatchRowTracker::with_exact_limit(options.duplicate_rows_exact_limit());
        self.key_tracker = dataprof_runtime::CompositeKeyTracker::new(options);
        self.timeliness_window = window;
        self.timeliness_clock_mode = mode;
        self.temporal_pairs = TemporalPairTracker::new(&options.semantic_hints().temporal_pairs);
        if !self.column_order.is_empty() {
            self.temporal_pairs.register_columns(&self.column_order);
        }
        self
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
        self.options.validate_null_values(
            &schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect::<Vec<_>>(),
        )?;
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

        self.options.validate_unique_count_exact_limits(&names)?;
        self.options.validate_unique_keys(&names)?;
        for field in schema.fields() {
            if self.key_tracker.contains(field.name())
                && !dataprof_metrics::stats::canonical_value::supports_arrow_type(
                    &logical_arrow_type(field.data_type()),
                )
            {
                self.key_tracker.unsupported_field(field.name());
            }
            let column_name = field.name().to_string();
            let exact_limit = self.options.unique_count_exact_limit(&column_name);
            if let Entry::Vacant(entry) = self.column_analyzers.entry(column_name.clone()) {
                self.column_order.push(column_name);
                let mut analyzer = ColumnAnalyzer::with_exact_limit_and_timeliness(
                    field.data_type(),
                    exact_limit,
                    self.timeliness_window,
                );
                // Every caller of this analyzer holds a declared Arrow schema:
                // a Parquet file's, or the one an Arrow producer exported. The
                // declaration is the field as given, before
                // `logical_arrow_type` strips its encoding (#906).
                analyzer.native_type =
                    Some(NativeType::new(NativeType::ARROW, arrow_type_name(field)));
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
        self.process_batch_with_markers(batch, container_markers, &[])
    }

    /// [`Self::process_batch_with_container_markers`], plus typed scalar
    /// markers in the same layout. A true flag tags a non-null cell as a value
    /// that was a boolean, temporal or infinite number before it became text,
    /// so a configured text null vocabulary leaves it present, as it leaves a
    /// typed Arrow value. Nothing else reads them.
    #[doc(hidden)]
    pub fn process_batch_with_markers(
        &mut self,
        batch: &RecordBatch,
        container_markers: &[Option<&[bool]>],
        scalar_markers: &[Option<&[bool]>],
    ) -> Result<(), DataProfilerError> {
        for (label, layout) in [("container", container_markers), ("scalar", scalar_markers)] {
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
        self.total_rows += batch.num_rows();
        self.row_tracker
            .observe_batch(batch, &classified, container_markers);

        for (column_index, column) in classified.iter().enumerate() {
            let schema = batch.schema();
            let field = schema.field(column_index);
            let column_name = field.name().to_string();
            let analyzer = self
                .column_analyzers
                .get_mut(&column_name)
                .expect("schema initialization creates every column analyzer");

            if container_markers.get(column_index).is_some_and(|markers| {
                markers.is_some_and(|markers| markers.iter().any(|&marked| marked))
            }) {
                analyzer.fingerprint.withhold();
            }
            // A later batch may carry a column in another type; profile it in
            // the type the first batch fixed, as `process_array` does.
            if column.data_type() != &analyzer.data_type {
                let decoded = arrow::compute::cast(column.as_ref(), &analyzer.data_type)?;
                analyzer.process_decoded_array(decoded.as_ref(), missing[column_index])?;
            } else {
                analyzer.process_decoded_array(column.as_ref(), missing[column_index])?;
            }
        }

        let held: usize = self
            .column_analyzers
            .values()
            .map(|analyzer| analyzer.cardinality.budgeted_exact_bytes())
            .sum::<usize>()
            + self.row_tracker.exact_bytes();
        if held > self.exact_sets_budget {
            let mut columns =
                in_column_order(&mut self.column_analyzers, &self.column_order, |analyzer| {
                    &mut analyzer.cardinality
                });
            self.row_tracker
                .bound_exact_sets(&mut columns, self.exact_sets_budget);
        }
        Ok(())
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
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
            let values = classified[index].clone();
            fields.push((field.name(), values));
        }
        for row in 0..batch.num_rows() {
            for (name, values) in &fields {
                self.key_tracker
                    .present_arrow_field(name, values.as_ref(), row)?;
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

    /// Full-stream row-duplicate counts, or `None` when no rows were seen or
    /// the batches could not be signed (see the internal `BatchRowTracker`).
    pub fn row_duplicate_summary(&self) -> Option<RowDuplicateSummary> {
        self.row_tracker.summary()
    }

    /// Full-stream complete-record counts across every observed batch.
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
            .map(|analyzer| analyzer.missing_count)
    }

    /// Present-cell count for `column` before text null-vocabulary matching.
    #[doc(hidden)]
    pub fn column_present_count(&self, column: &str) -> Option<usize> {
        self.column_analyzers
            .get(column)
            .map(|analyzer| analyzer.total_count.saturating_sub(analyzer.missing_count))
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
            analyzer.native_type = native_type;
        }
    }

    pub fn create_sample_columns(&self) -> HashMap<String, Vec<String>> {
        let mut samples = HashMap::new();
        for (name, analyzer) in &self.column_analyzers {
            samples.insert(name.clone(), analyzer.sample_values.samples().to_vec());
        }
        samples
    }

    /// Per-column lexical and quality counters accumulated over every processed
    /// value (#788 step 2).
    pub fn lexical_tallies(&self) -> HashMap<String, LexicalTally> {
        self.column_analyzers
            .iter()
            .map(|(name, analyzer)| (name.clone(), analyzer.lexical.clone()))
            .collect()
    }

    /// Full-stream timeliness accumulators over every processed value and row
    /// (#788 step 4).
    pub fn timeliness_tallies(&self) -> TimelinessTallies {
        TimelinessTallies {
            columns: self
                .column_analyzers
                .iter()
                .map(|(name, analyzer)| (name.clone(), analyzer.dates.clone()))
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
    matcher: dataprof_core::ColumnNullMatcher,
    data_type: arrow::datatypes::DataType,
    /// The type the source declared, when the schema the analyzer was seeded
    /// from is a declaration. `None` for an analyzer built on its own.
    native_type: Option<NativeType>,
    total_count: usize,
    null_count: usize,
    /// Typed nulls (Arrow logical nulls, struct parent nulls, and float `NaN`),
    /// distinct from text null-vocabulary matches.
    missing_count: usize,
    fingerprint: dataprof_metrics::stats::canonical_value::ColumnFingerprint,
    cardinality: CardinalityEstimator,
    numeric: NumericAccumulator,
    min_length: usize,
    max_length: usize,
    total_length: usize,
    true_count: usize,
    false_count: usize,
    sample_values: StreamReservoirSampler,
    /// Date statistics over every non-null value, independent of the
    /// sample (#1297).
    dates: DateTimeAccumulator,
    /// Lexical facts over every non-null rendered value, independent of the
    /// sample: the type of a column that reaches the profile as text,
    /// `type_homogeneity`, consistency, precision, accuracy rules and hint
    /// binding counts (#788).
    lexical: LexicalTally,
}

impl ColumnAnalyzer {
    pub fn new(data_type: &arrow::datatypes::DataType) -> Self {
        Self::with_exact_limit_and_timeliness(
            data_type,
            None,
            TimelinessWindow::from_config(&IsoQualityConfig::default(), None).0,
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
        let mut analyzer = Self::with_exact_limit_and_timeliness(
            data_type,
            options.unique_count_exact_limit(name),
            TimelinessWindow::from_config(&IsoQualityConfig::default(), options.reference_date()).0,
        );
        analyzer.matcher = options.null_values().for_column(name).clone();
        Ok(analyzer)
    }

    fn with_exact_limit_and_timeliness(
        data_type: &arrow::datatypes::DataType,
        exact_limit: Option<usize>,
        timeliness_window: TimelinessWindow,
    ) -> Self {
        use dataprof_metrics::stats::canonical_value::supports_arrow_type;

        let data_type = logical_arrow_type(data_type);
        let mut fingerprint =
            dataprof_metrics::stats::canonical_value::ColumnFingerprint::default();
        if !supports_arrow_type(&data_type) {
            fingerprint.withhold();
        }
        Self {
            // The physical encoding is stripped once, here, so nothing
            // downstream has to know about dictionaries or view layouts.
            data_type,
            matcher: Default::default(),
            native_type: None,
            total_count: 0,
            null_count: 0,
            missing_count: 0,
            fingerprint,
            cardinality: CardinalityEstimator::with_exact_limit(exact_limit),
            numeric: NumericAccumulator::new(),
            min_length: usize::MAX,
            max_length: 0,
            total_length: 0,
            true_count: 0,
            false_count: 0,
            sample_values: StreamReservoirSampler::new(NUMERIC_SAMPLE_CAP),
            dates: DateTimeAccumulator::with_timeliness_window(timeliness_window),
            lexical: LexicalTally::new(),
        }
    }

    /// Returns the value's class from the tally, for the fingerprint of a
    /// string column.
    fn offer_sample(&mut self, value: &str) -> Option<LexicalClass> {
        // Every rendering the sample is offered, so the tally classifies the
        // values the sample would hold if it held them all.
        let class = Some(self.lexical.record_present(value));
        self.dates.update_present(value);
        self.sample_values.offer(value);
        class
    }

    /// Whether this column's text rendering is an *encoding* of its values
    /// rather than the values themselves.
    ///
    /// This is the only thing re-inference has to know. Which types reach the
    /// text fallback at all is already answered by the arms above it, per
    /// analyzer — enumerating them here a second time is exactly the drift this
    /// change removes, and the two analyzers do not have the same native arms.
    ///
    /// The binary families are the one case where the samples are not the
    /// values: their formatter emits hex, so re-inferring reads the three bytes
    /// `abc` as the integer 616263 and reports a numeric column with that mean.
    /// What a binary column should report is #645.
    fn renders_values_as_encoded_bytes(&self) -> bool {
        use arrow::datatypes::DataType as ArrowDataType;

        matches!(
            &self.data_type,
            ArrowDataType::Binary | ArrowDataType::LargeBinary | ArrowDataType::FixedSizeBinary(_)
        )
    }

    pub fn process_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        let decoded = if array.data_type() == &self.data_type {
            make_array(array.to_data())
        } else {
            arrow::compute::cast(array, &self.data_type)?
        };
        let (classified, missing) = nulls::classify(&decoded, &self.matcher, None, None)?;
        self.process_decoded_array(classified.as_ref(), missing)
    }

    fn process_decoded_array(
        &mut self,
        array: &dyn Array,
        missing: usize,
    ) -> Result<(), DataProfilerError> {
        self.total_count += array.len();
        // logical_null_count, not null_count: a NullArray has no validity
        // buffer, so the physical count reports 0 nulls for an all-null array.
        let logical_nulls = array.logical_null_count();
        self.null_count += logical_nulls;
        self.missing_count += missing;

        use arrow::datatypes::DataType as ArrowDataType;
        // Text needs column-wide slash order. Float32 uses the same lossless
        // promotion as its numeric statistics and Parquet/Arrow parity.
        if !matches!(
            array.data_type(),
            ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Float32
        ) {
            self.fingerprint.update_arrow(array)?;
        }

        match array.data_type() {
            arrow::datatypes::DataType::Null => {
                // Every slot of a NullArray is null, but is_null() is false on
                // all of them (no validity buffer), so the generic path below
                // would fabricate one string value per null slot.
            }
            arrow::datatypes::DataType::Float64 => {
                self.process_float64_array(downcast_array::<Float64Array>(array)?)?;
            }
            arrow::datatypes::DataType::Float32 => {
                self.process_float32_array(downcast_array::<Float32Array>(array)?)?;
            }
            arrow::datatypes::DataType::Int64 => {
                self.process_int64_array(downcast_array::<Int64Array>(array)?)?;
            }
            arrow::datatypes::DataType::Int32 => {
                self.process_int32_array(downcast_array::<Int32Array>(array)?)?;
            }
            arrow::datatypes::DataType::Int16 => {
                self.process_int16_array(downcast_array::<Int16Array>(array)?)?;
            }
            arrow::datatypes::DataType::Int8 => {
                self.process_int8_array(downcast_array::<Int8Array>(array)?)?;
            }
            arrow::datatypes::DataType::UInt64 => {
                self.process_uint64_array(downcast_array::<UInt64Array>(array)?)?;
            }
            arrow::datatypes::DataType::UInt32 => {
                self.process_uint32_array(downcast_array::<UInt32Array>(array)?)?;
            }
            arrow::datatypes::DataType::UInt16 => {
                self.process_uint16_array(downcast_array::<UInt16Array>(array)?)?;
            }
            arrow::datatypes::DataType::UInt8 => {
                self.process_uint8_array(downcast_array::<UInt8Array>(array)?)?;
            }
            arrow::datatypes::DataType::Utf8 => {
                self.process_string_array(downcast_array::<StringArray>(array)?)?;
            }
            arrow::datatypes::DataType::LargeUtf8 => {
                self.process_large_string_array(downcast_array::<LargeStringArray>(array)?)?;
            }
            arrow::datatypes::DataType::Boolean => {
                self.process_boolean_array(downcast_array::<BooleanArray>(array)?)?;
            }
            arrow::datatypes::DataType::Date32 => {
                self.process_date32_array(downcast_array::<Date32Array>(array)?)?;
            }
            arrow::datatypes::DataType::Date64 => {
                self.process_date64_array(downcast_array::<Date64Array>(array)?)?;
            }
            arrow::datatypes::DataType::Timestamp(_, _) => {
                self.process_timestamp_array(array)?;
            }
            arrow::datatypes::DataType::Binary => {
                self.process_binary_array(downcast_array::<BinaryArray>(array)?)?;
            }
            arrow::datatypes::DataType::LargeBinary => {
                self.process_binary_array(downcast_array::<LargeBinaryArray>(array)?)?;
            }
            arrow::datatypes::DataType::Decimal32(_, _) => {
                self.process_decimal_array(downcast_array::<Decimal32Array>(array)?)?;
            }
            arrow::datatypes::DataType::Decimal64(_, _) => {
                self.process_decimal_array(downcast_array::<Decimal64Array>(array)?)?;
            }
            arrow::datatypes::DataType::Decimal128(_, _) => {
                self.process_decimal_array(downcast_array::<Decimal128Array>(array)?)?;
            }
            arrow::datatypes::DataType::Decimal256(_, _) => {
                self.process_decimal_array(downcast_array::<Decimal256Array>(array)?)?;
            }
            arrow::datatypes::DataType::Duration(_) => {
                self.process_duration_array(array)?;
            }
            // A container is counted above and nothing more: every value-level
            // measurement of it would be a measurement of Arrow's display
            // string, which no other input path produces (#637).
            data_type if data_type_from_arrow_type(data_type) == Some(DataType::Nested) => {}
            _ => {
                self.process_generic_array(array)?;
            }
        }

        Ok(())
    }

    fn process_float64_array(&mut self, array: &Float64Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                // NaN is already masked. Infinity remains present but invalid.
                if value.is_finite() {
                    self.update_numeric_stats(value);
                }
                // `{:?}` keeps the decimal point on integral floats ("100.0",
                // not "100"), matching Python `str(float)`, JSON numbers, and
                // database float decoding so literal decimal scale agrees
                // across routes.
                let text = format!("{value:?}");
                self.update_text_stats(&text);
                self.offer_sample(&text);
                self.cardinality.insert_owned(text);
            }
        }
        Ok(())
    }

    fn process_float32_array(&mut self, array: &Float32Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                if value_f64.is_finite() {
                    self.update_numeric_stats(value_f64);
                }
                // The promoted value, not the shortest Float32 text: median and
                // mode come from these samples, so they must read the number the
                // exact aggregates read. `{:?}` keeps the decimal point on
                // integral floats ("100.0") to match Float64 and text routes.
                let text = format!("{value_f64:?}");
                self.update_text_stats(&text);
                self.fingerprint.update_float(value_f64);
                self.offer_sample(&text);
                self.cardinality.insert_owned(text);
            }
        }
        Ok(())
    }

    fn record_integer_text(&mut self, text: String) {
        // An identifier hint can select text statistics after the scan.
        self.update_text_stats(&text);
        self.offer_sample(&text);
        self.cardinality.insert_owned(text);
    }

    fn process_int64_array(&mut self, array: &Int64Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                self.numeric.update_integer(value);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_int32_array(&mut self, array: &Int32Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_int16_array(&mut self, array: &Int16Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_int8_array(&mut self, array: &Int8Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_uint64_array(&mut self, array: &UInt64Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                self.numeric.update_unsigned(value);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_uint32_array(&mut self, array: &UInt32Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_uint16_array(&mut self, array: &UInt16Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_uint8_array(&mut self, array: &UInt8Array) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                let value_f64 = value as f64;
                self.update_numeric_stats(value_f64);
                self.record_integer_text(value.to_string());
            }
        }
        Ok(())
    }

    fn process_string_array(&mut self, array: &StringArray) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                self.update_text_stats(value);
                // Utf8 columns often carry numeric content (the Arrow CSV
                // reader may deliver strings): keep the exact accumulators
                // fed so numeric stats never fall back to the sample.
                // decode-audit: no-data — a cell that does not parse is a
                // non-numeric value, excluded from numeric stats by design.
                if let Some(number) = ParsedNumber::parse(value) {
                    self.numeric.update_number(number);
                }
                self.cardinality.insert(value);
                let class = self.offer_sample(value);
                self.fingerprint.update_classified_text(value, class);
            }
        }
        Ok(())
    }

    fn process_large_string_array(
        &mut self,
        array: &LargeStringArray,
    ) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                self.update_text_stats(value);
                // decode-audit: no-data — a cell that does not parse is a
                // non-numeric value, excluded from numeric stats by design.
                if let Some(number) = ParsedNumber::parse(value) {
                    self.numeric.update_number(number);
                }
                self.cardinality.insert(value);
                let class = self.offer_sample(value);
                self.fingerprint.update_classified_text(value, class);
            }
        }
        Ok(())
    }

    fn process_boolean_array(&mut self, array: &BooleanArray) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                let value = array.value(index);
                if value {
                    self.true_count += 1;
                } else {
                    self.false_count += 1;
                }
                let value_str = if value { "True" } else { "False" };
                self.update_text_stats(value_str);
                self.cardinality.insert(value_str);
                self.offer_sample(value_str);
            }
        }
        Ok(())
    }

    fn process_date32_array(&mut self, array: &Date32Array) -> Result<(), DataProfilerError> {
        let formatter = ArrayFormatter::try_new(array, &Default::default())?;
        for index in 0..array.len() {
            if !array.is_null(index) {
                let days = array.value(index);
                self.update_numeric_stats(days as f64);
                let date_str = formatter.value(index).to_string();
                self.update_text_stats(&date_str);
                self.cardinality.insert(&date_str);
                self.offer_sample(&date_str);
            }
        }
        Ok(())
    }

    fn process_date64_array(&mut self, array: &Date64Array) -> Result<(), DataProfilerError> {
        let formatter = ArrayFormatter::try_new(array, &Default::default())?;
        for index in 0..array.len() {
            if !array.is_null(index) {
                let millis = array.value(index);
                self.update_numeric_stats(millis as f64);
                let datetime_str = formatter.value(index).to_string();
                self.update_text_stats(&datetime_str);
                self.cardinality.insert(&datetime_str);
                self.offer_sample(&datetime_str);
            }
        }
        Ok(())
    }

    fn process_timestamp_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        use arrow::array::PrimitiveArray;

        let formatter = ArrayFormatter::try_new(array, &Default::default())?;

        if let Some(ts_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampNanosecondType>>()
        {
            for index in 0..ts_array.len() {
                if !ts_array.is_null(index) {
                    let ts_value = ts_array.value(index);
                    self.update_numeric_stats(ts_value as f64);
                    let ts_str = formatter.value(index).to_string();
                    self.update_text_stats(&ts_str);
                    self.cardinality.insert(&ts_str);
                    self.offer_sample(&ts_str);
                }
            }
        } else if let Some(ts_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampMicrosecondType>>()
        {
            for index in 0..ts_array.len() {
                if !ts_array.is_null(index) {
                    let ts_value = ts_array.value(index);
                    self.update_numeric_stats(ts_value as f64);
                    let ts_str = formatter.value(index).to_string();
                    self.update_text_stats(&ts_str);
                    self.cardinality.insert(&ts_str);
                    self.offer_sample(&ts_str);
                }
            }
        } else if let Some(ts_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampMillisecondType>>()
        {
            for index in 0..ts_array.len() {
                if !ts_array.is_null(index) {
                    let ts_value = ts_array.value(index);
                    self.update_numeric_stats(ts_value as f64);
                    let ts_str = formatter.value(index).to_string();
                    self.update_text_stats(&ts_str);
                    self.cardinality.insert(&ts_str);
                    self.offer_sample(&ts_str);
                }
            }
        } else if let Some(ts_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::TimestampSecondType>>()
        {
            for index in 0..ts_array.len() {
                if !ts_array.is_null(index) {
                    let ts_value = ts_array.value(index);
                    self.update_numeric_stats(ts_value as f64);
                    let ts_str = formatter.value(index).to_string();
                    self.update_text_stats(&ts_str);
                    self.cardinality.insert(&ts_str);
                    self.offer_sample(&ts_str);
                }
            }
        }

        Ok(())
    }

    /// Distinct values are counted by their bytes, keyed by Arrow's hex
    /// rendering: the key `FixedSizeBinary` already gets through the generic
    /// fallback, so every binary layout counts the same data the same way. The
    /// key used to be the byte length, so 500 distinct 16-byte tokens counted
    /// as one value and the column was reported as constant.
    ///
    /// No text lengths are taken here; see `to_column_profile`.
    fn process_binary_array<O: OffsetSizeTrait>(
        &mut self,
        array: &GenericBinaryArray<O>,
    ) -> Result<(), DataProfilerError> {
        let formatter = ArrayFormatter::try_new(array, &Default::default()).map_err(|error| {
            DataProfilerError::arrow_with_source(
                format!("no hex rendering for {} column: {error}", array.data_type()),
                error,
            )
        })?;
        // One buffer for every key: the estimator keeps a fingerprint, not the
        // text, so a large blob's rendering only has to exist while it is hashed.
        let mut key = String::new();
        for index in 0..array.len() {
            if !array.is_null(index) {
                let len = array.value(index).len();
                key.clear();
                write!(key, "{}", formatter.value(index))
                    .map_err(DataProfilerError::arrow_error_from)?;
                self.cardinality.insert(&key);
                self.offer_sample(&format!("<binary:{len} bytes>"));
            }
        }
        Ok(())
    }

    /// A decimal's stored integer is its value times `10^scale`: `1234.56` in a
    /// `decimal128(10, 2)` column is stored as `123456`. Feeding that integer
    /// to the statistics reported every scaled decimal column `10^scale` times
    /// too large, and a `decimal256` column never read its values at all.
    ///
    /// Arrow's own rendering applies the scale, negative scales included, so
    /// each value is read through it: the number parsed from it is correctly
    /// rounded, and the text it leaves for samples and distinct counts is the
    /// one a CSV of the same data holds. A scale-0 decimal beyond 2^53, such
    /// as a `decimal(20, 0)` column of 64-bit ids or epoch nanoseconds, keeps
    /// its exact integer for the spread, as an `Int64` column does (#877).
    /// The text is known to be a decimal's, so `parse_decimal` keeps every
    /// value of 11 digits or more exact for the spread, and the samples are
    /// read the same way (#1149).
    fn process_decimal_value(&mut self, rendered: String) -> Result<(), DataProfilerError> {
        // Every decimal Arrow stores is finite in f64: `decimal256` holds at
        // most 76 digits, far inside the f64 range.
        let number = ParsedNumber::parse_decimal(&rendered).ok_or_else(|| {
            DataProfilerError::MetricsCalculationError {
                message: format!("decimal value {rendered:?} did not parse as a number"),
            }
        })?;
        self.numeric.update_number(number);
        self.update_text_stats(&rendered);
        self.cardinality.insert(&rendered);
        self.offer_sample(&rendered);
        Ok(())
    }

    /// Every width is read the same way. `decimal32` and `decimal64` used to
    /// reach the generic text formatter, so a scale-0 column typed as an
    /// integer and 17 digits read as the float they might be, where the same
    /// values as a `decimal128` are a float column held exactly (#1157).
    fn process_decimal_array<T: arrow::datatypes::DecimalType>(
        &mut self,
        array: &PrimitiveArray<T>,
    ) -> Result<(), DataProfilerError> {
        for index in 0..array.len() {
            if !array.is_null(index) {
                self.process_decimal_value(array.value_as_string(index))?;
            }
        }
        Ok(())
    }

    fn process_duration_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        use arrow::array::PrimitiveArray;

        if let Some(dur_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationNanosecondType>>()
        {
            for index in 0..dur_array.len() {
                if !dur_array.is_null(index) {
                    let dur_value = dur_array.value(index);
                    self.numeric.update_integer(dur_value);
                    let dur_str = format!("dur:{}ns", dur_value);
                    self.update_text_stats(&dur_str);
                    self.cardinality.insert(&dur_str);
                    self.offer_sample(&dur_str);
                }
            }
        } else if let Some(dur_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationMicrosecondType>>()
        {
            for index in 0..dur_array.len() {
                if !dur_array.is_null(index) {
                    let dur_value = dur_array.value(index);
                    self.numeric.update_integer(dur_value);
                    let dur_str = format!("dur:{}us", dur_value);
                    self.update_text_stats(&dur_str);
                    self.cardinality.insert(&dur_str);
                    self.offer_sample(&dur_str);
                }
            }
        } else if let Some(dur_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationMillisecondType>>()
        {
            for index in 0..dur_array.len() {
                if !dur_array.is_null(index) {
                    let dur_value = dur_array.value(index);
                    self.numeric.update_integer(dur_value);
                    let dur_str = format!("dur:{}ms", dur_value);
                    self.update_text_stats(&dur_str);
                    self.cardinality.insert(&dur_str);
                    self.offer_sample(&dur_str);
                }
            }
        } else if let Some(dur_array) = array
            .as_any()
            .downcast_ref::<PrimitiveArray<arrow::datatypes::DurationSecondType>>()
        {
            for index in 0..dur_array.len() {
                if !dur_array.is_null(index) {
                    let dur_value = dur_array.value(index);
                    self.numeric.update_integer(dur_value);
                    let dur_str = format!("dur:{}s", dur_value);
                    self.update_text_stats(&dur_str);
                    self.cardinality.insert(&dur_str);
                    self.offer_sample(&dur_str);
                }
            }
        }

        Ok(())
    }

    fn process_generic_array(&mut self, array: &dyn Array) -> Result<(), DataProfilerError> {
        match ArrayFormatter::try_new(array, &Default::default()) {
            Ok(formatter) => {
                for index in 0..array.len() {
                    if !array.is_null(index) {
                        let value_str = formatter.value(index).to_string();
                        self.update_text_stats(&value_str);
                        self.offer_sample(&value_str);
                        self.cardinality.insert_owned(value_str);
                    }
                }
            }
            // A fabricated `<type:value_N>` per row used to stand in here. It
            // made every row distinct, so a column dataprof could not read at
            // all reported full cardinality and a uniqueness ratio of 1.0 — a
            // decode failure turned into a plausible number, which is the worst
            // bug class for a profiler.
            Err(error) => {
                return Err(DataProfilerError::arrow_with_source(
                    format!(
                        "no text rendering for {} column: {error}",
                        array.data_type()
                    ),
                    error,
                ));
            }
        }
        Ok(())
    }

    fn update_numeric_stats(&mut self, value: f64) {
        debug_assert!(value.is_finite());
        self.numeric.update(value);
    }

    /// Exact aggregates over every numeric value processed, independent of the
    /// bounded reservoir sample. `None` when the column saw no numeric values.
    fn exact_numeric_aggregates(&self) -> Option<ExactNumericAggregates> {
        let (min, max) = (self.numeric.min()?, self.numeric.max()?);
        Some(ExactNumericAggregates {
            min,
            max,
            mean: self.numeric.mean(),
            std_dev: self.numeric.sample_std_dev(),
            variance: self.numeric.sample_variance(),
            count: self.numeric.count() as usize,
            min_value: self.numeric.min_value(),
            max_value: self.numeric.max_value(),
        })
    }

    fn update_text_stats(&mut self, value: &str) {
        // Unicode scalar values, not UTF-8 bytes: see `dataprof_core::text_units`.
        let len = char_len(value);
        self.min_length = self.min_length.min(len);
        self.max_length = self.max_length.max(len);
        self.total_length += len;
    }

    pub fn to_column_profile(
        &self,
        name: String,
        skip_statistics: bool,
        skip_patterns: bool,
        locale: Option<Locale>,
        semantic_hints: &SemanticHints,
    ) -> ColumnProfile {
        let data_type = match self.infer_data_type() {
            // An identifier hint types text. A container stays a container, or
            // the hint would bring back the display-string statistics (#637).
            DataType::Nested => DataType::Nested,
            _ if semantic_hints.is_identifier_column(&name) => DataType::Identifier,
            inferred => inferred,
        };
        let avg_length = if self.total_count > self.null_count {
            self.total_length as f64 / (self.total_count - self.null_count) as f64
        } else {
            0.0
        };

        // A binary value has no characters. The only text this column holds is
        // a rendering of its bytes (hex, or the `<binary:N bytes>` sample), so
        // anything built from text would measure that rendering: a 2-byte value
        // reported length 10, and 8-byte fingerprints whose hex is all digits
        // matched Credit Card (#852). Both are skipped rather than computed and
        // discarded. Patterns are then `None`, not empty: the bytes were never
        // scanned, so sensitivity is unknown, not absent. Both stay absent until
        // #645 decides what a binary column reports.
        let encoded_bytes = self.renders_values_as_encoded_bytes();
        build_column_profile(
            ColumnProfileInput {
                name,
                data_type,
                total_count: self.total_count,
                null_count: self.null_count,
                unique_count: Some(self.cardinality.estimate()),
                unique_count_is_approximate: Some(self.cardinality.is_approximate()),
                unique_count_lower_bound: Some(self.cardinality.distinct_lower_bound()),
                sample_values: self.sample_values.samples(),
                text_lengths: Some(TextLengths {
                    min_length: self.min_length,
                    max_length: self.max_length,
                    avg_length,
                }),
                boolean_counts: if matches!(self.data_type, arrow::datatypes::DataType::Boolean) {
                    Some((self.true_count, self.false_count))
                } else {
                    None
                },
                skip_statistics: skip_statistics || encoded_bytes,
                skip_patterns: skip_patterns || encoded_bytes,
                locale,
                exact_numeric: self.exact_numeric_aggregates(),
                exact_date_matches: Some(if encoded_bytes {
                    0
                } else {
                    self.lexical.temporal_match_count()
                }),
                exact_dates: Some(&self.dates),
                exact_lexical: Some(&self.lexical),
                decimal_values: matches!(
                    self.data_type,
                    arrow::datatypes::DataType::Decimal32(_, _)
                        | arrow::datatypes::DataType::Decimal64(_, _)
                        | arrow::datatypes::DataType::Decimal128(_, _)
                        | arrow::datatypes::DataType::Decimal256(_, _)
                ),
            }
            .with_native_type(self.native_type.clone())
            .with_fingerprint(self.fingerprint.finish(self.total_count, self.null_count)),
        )
    }

    fn infer_data_type(&self) -> DataType {
        if let Some(decided) = data_type_from_arrow_type(&self.data_type) {
            return decided;
        }

        // Everything left reached the profile as text: `Utf8`/`LargeUtf8`
        // natively, and every type without an arm through the generic
        // formatter. Where those samples are the values themselves, only they
        // say what the column holds, so they are re-inferred rather than
        // declared `String` — which is what made a dictionary of digits profile
        // as text while the same digits written plain profiled as integers.
        // Where the rendering is an encoding rather than the value (hex, for
        // binary), re-inference would read the encoding as data, so the column
        // stays text.
        if self.renders_values_as_encoded_bytes() {
            DataType::String
        } else {
            self.lexical.data_type()
        }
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
                let got = (
                    analyzer.min_length,
                    analyzer.max_length,
                    analyzer.total_length,
                );
                let want = (shortest, longest, shortest + longest);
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
