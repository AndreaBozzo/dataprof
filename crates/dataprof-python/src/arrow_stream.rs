//! Incremental, owning import of one-shot Arrow C Stream producers.
//!
//! Drive `FFI_ArrowArrayStream`'s callbacks directly: arrow-rs's
//! `RecordBatchStreamReader` panics on a producer that omits `get_schema` or
//! `get_next`, folds the producer's message into one error string instead of a
//! cause, and drops the struct-level null mask rather than propagating it to
//! child columns. All three are valid inputs that must stay catchable or
//! faithful on the Python side, with the producer cause intact.
//!
//! `FFI_ArrowArrayStream`'s own `Drop` invokes `release` directly. Releasing a
//! reader can wait for producer I/O threads that need the interpreter, so
//! `DetachedStream` wraps `FFI_ArrowArrayStream` and drops it detached from the
//! Python GIL on every exit path (#1132).
#![allow(unsafe_code)]

use std::ffi::CStr;
use std::sync::Arc;

use arrow::array::{ArrayData, OffsetSizeTrait, RecordBatch, StructArray};
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use dataprof::{
    BatchInput, BatchMarkers, BatchSource, BatchStage, DataProfilerError, DataSource, FileFormat,
    NativeType, SourceBatch,
};
use dataprof_core::StreamSourceSystem;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyIterator};

use crate::arrow_export::{
    FrameBatches, ImportedFrame, convert_pandas_to_batches, is_pandas_frame_item,
    validate_imported_array,
};
use crate::config::PyProfilerConfig;
use crate::errors::{BatchFault, analysis_error_to_py, arrow_error_to_py};
use crate::types::PyProfileReport;

/// Owns an `FFI_ArrowArrayStream` and drops it detached from the Python GIL.
///
/// `FFI_ArrowArrayStream` already implements `Send`, so moving it into
/// `py.detach` needs no `unsafe impl Send`.
struct DetachedStream(Option<FFI_ArrowArrayStream>);

impl DetachedStream {
    fn new(stream: FFI_ArrowArrayStream) -> Self {
        Self(Some(stream))
    }

    fn get(&self) -> &FFI_ArrowArrayStream {
        self.0.as_ref().expect("live detached stream")
    }

    fn get_mut(&mut self) -> &mut FFI_ArrowArrayStream {
        self.0.as_mut().expect("live detached stream")
    }

    fn into_inner(mut self) -> FFI_ArrowArrayStream {
        self.0.take().expect("live detached stream")
    }
}

impl Drop for DetachedStream {
    fn drop(&mut self) {
        if let Some(stream) = self.0.take()
            && stream.release().is_some()
        {
            // Detached like every other callback: releasing a reader can wait
            // for I/O threads that need the interpreter.
            Python::attach(|py| py.detach(|| drop(stream)));
        }
    }
}

/// Own the moved C struct, releasing it on every success/error path. Callbacks
/// run detached from Python: a producer may wait on its own threads, and those
/// may need the interpreter (a PyArrow scanner reading through a filesystem
/// written in Python). A callback that runs Python on this thread takes the
/// GIL itself, as PyArrow's exported readers and ctypes callbacks do.
struct ImportedStream {
    stream: DetachedStream,
    schema: SchemaRef,
    /// Struct data type with `nullable = true` on fields that may hold nulls,
    /// so arrow-rs validation accepts batches whose `not null` columns carry
    /// nulls while `schema` keeps the producer's declared types (#1483).
    relaxed_data_type: DataType,
}

impl ImportedStream {
    fn new(source: &Bound<'_, PyAny>) -> PyResult<Self> {
        let capsule = source.call_method0("__arrow_c_stream__")?;
        let capsule = capsule.cast::<PyCapsule>()?;
        let pointer = capsule
            .pointer_checked(Some(c"arrow_array_stream"))
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule named 'arrow_array_stream'"))?;
        // SAFETY: the named capsule contains an FFI_ArrowArrayStream. `from_raw`
        // moves it out and leaves an empty (NULL release) struct in the capsule
        // slot, so the capsule destructor cannot release it a second time.
        let mut stream = DetachedStream::new(unsafe {
            FFI_ArrowArrayStream::from_raw(pointer.as_ptr().cast::<FFI_ArrowArrayStream>())
        });
        if stream.get().release().is_none() {
            return Err(PyValueError::new_err(
                "Arrow stream was already consumed or released",
            ));
        }
        let get_schema = stream.get().get_schema().ok_or_else(|| {
            PyTypeError::new_err("Arrow stream is missing its get_schema callback")
        })?;
        if stream.get().get_next().is_none() {
            return Err(PyTypeError::new_err(
                "Arrow stream is missing its get_next callback",
            ));
        }
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: `get_schema` was read from `stream`, which is owned and live,
        // and `schema` is an initialized empty FFI struct.
        let status = {
            let stream_ref = stream.get_mut();
            source
                .py()
                .detach(|| unsafe { get_schema(stream_ref, &mut schema) })
        };
        if status != 0 {
            return Err(stream_error(
                source.py(),
                stream.get_mut(),
                "schema",
                status,
            ));
        }
        // A stream of something other than record batches (a top-level
        // schema that is not a struct, such as a pandas Series) is the wrong
        // kind of object: TypeError. A struct schema whose columns fail to
        // decode is malformed input, as on the table route: ValueError with
        // the Arrow error as its cause.
        if schema.format() != "+s" {
            return Err(PyTypeError::new_err(format!(
                "Arrow stream must expose a record-batch schema, got format {:?}",
                schema.format()
            )));
        }
        let schema = Schema::try_from(&schema).map_err(|error| {
            arrow_error_to_py(error, "Arrow stream must expose a record-batch schema: ")
        })?;
        let schema = Arc::new(schema);
        let relaxed_data_type = dataprof_parquet::relax_data_type_nullability(&DataType::Struct(
            schema.fields().clone(),
        ));
        Ok(Self {
            stream,
            schema,
            relaxed_data_type,
        })
    }

    /// The next batch, unmasked, with the struct's null mask when it has null
    /// rows.
    fn next(&mut self, py: Python<'_>, remaining: Option<usize>) -> PyResult<Option<SourceBatch>> {
        let mut array = FFI_ArrowArray::empty();
        let get_next = self
            .stream
            .get()
            .get_next()
            .expect("validated stream callback");
        let stream = self.stream.get_mut();
        // SAFETY: `get_next` was read from `stream`, which is owned and live,
        // and `array` is a valid empty output slot.
        let status = py.detach(|| unsafe { get_next(stream, &mut array) });
        if status != 0 {
            return Err(stream_error(py, stream, "batch", status));
        }
        if array.is_released() {
            return Ok(None);
        }
        import_ffi_array_to_batch(array, self.relaxed_data_type.clone(), remaining).map(Some)
    }
}

/// Drop the child values that no row of `data` refers to. A producer that cuts
/// one long list column into small batches exports the whole child with each of
/// them, and validating and sorting it again per batch would be quadratic.
///
/// Expects `data.validate()` to have passed, which covers child lengths. The
/// offsets of the slice are still unchecked, so a list with one out of range is
/// returned as it came, for `validate_full()` to refuse.
fn trim_children(data: ArrayData) -> ArrayData {
    let (offset, len) = (data.offset(), data.len());
    let trimmed = match data.data_type() {
        DataType::Struct(_) => {
            let children = data.child_data().iter();
            let children = children.map(|child| trim_children(child.slice(offset, len)));
            let children = children.collect();
            data.into_builder().offset(0).child_data(children)
        }
        DataType::FixedSizeList(_, size) => {
            let size = *size as usize; // `validate()` refuses a negative size
            let child = data.child_data()[0].slice(offset * size, len * size);
            let children = vec![trim_children(child)];
            data.into_builder().offset(0).child_data(children)
        }
        DataType::List(_) | DataType::Map(_, _) => return trim_list::<i32>(data),
        DataType::LargeList(_) => return trim_list::<i64>(data),
        _ => return data,
    };
    // SAFETY: the caller runs `validate_full()` before any typed access.
    unsafe { trimmed.build_unchecked() }
}

fn trim_list<O: OffsetSizeTrait>(data: ArrayData) -> ArrayData {
    if data.is_empty() {
        return ArrayData::new_empty(data.data_type());
    }
    let offsets = &data.buffer::<O>(0)[..=data.len()];
    let (first, last) = (offsets[0], offsets[data.len()]);
    let child = &data.child_data()[0];
    let (Some(start), Some(end)) = (first.to_usize(), last.to_usize()) else {
        return data;
    };
    if end > child.len() || offsets.iter().any(|o| *o < first || *o > last) {
        return data;
    }
    let child = trim_children(child.slice(start, end - start));
    let offsets: Buffer = offsets.iter().map(|o| *o - first).collect();
    let trimmed = data.into_builder().offset(0);
    let trimmed = trimmed.buffers(vec![offsets]).child_data(vec![child]);
    // SAFETY: as in `trim_children`.
    unsafe { trimmed.build_unchecked() }
}

fn import_ffi_array_to_batch(
    array: FFI_ArrowArray,
    relaxed_data_type: DataType,
    remaining: Option<usize>,
) -> PyResult<SourceBatch> {
    // SAFETY: the producer supplied a C Data Interface array described by
    // the stream schema. Ownership moves into ArrayData, which releases it
    // even if conversion/validation fails. Validate before typed access.
    let data = unsafe { arrow::ffi::from_ffi_and_data_type(array, relaxed_data_type) }
        .map_err(|error| arrow_error_to_py(error, "Arrow stream batch import failed: "))?;
    // FFI trusts the producer's pointers and buffer sizes. List and map
    // offsets don't size their children: validate child bounds before slicing,
    // then validate every offset in the requested slice before typed access.
    data.validate().map_err(|error| {
        arrow_error_to_py(
            error,
            "Arrow stream batch violates the Arrow columnar spec: ",
        )
    })?;
    let data = match remaining {
        Some(limit) => data.slice(0, limit.min(data.len())),
        None => data,
    };
    let data = trim_children(data);
    // Value validation is O(n), so only validate the requested row slice.
    data.validate_full().map_err(|error| {
        arrow_error_to_py(
            error,
            "Arrow stream batch violates the Arrow columnar spec: ",
        )
    })?;
    let array = StructArray::from(data);
    dataprof_parquet::struct_array_into_parts(&array)
        .map(|(batch, row_nulls)| SourceBatch {
            batch,
            row_nulls,
            markers: BatchMarkers::default(),
        })
        .map_err(|error| arrow_error_to_py(error, ""))
}

/// The C interface carries error text, not a Python exception object. Copy it
/// before releasing the stream, retaining it as the explicit Python cause.
fn stream_error(
    py: Python<'_>,
    stream: &mut FFI_ArrowArrayStream,
    stage: &str,
    status: i32,
) -> PyErr {
    let message = stream.get_last_error().and_then(|callback| {
        py.detach(|| {
            // SAFETY: callback belongs to the live stream; the returned string
            // is borrowed only until the next callback, and is copied here
            // immediately.
            let pointer = unsafe { callback(stream) };
            if pointer.is_null() {
                None
            } else {
                Some(
                    unsafe { CStr::from_ptr(pointer) }
                        .to_string_lossy()
                        .into_owned(),
                )
            }
        })
    });
    let error = PyRuntimeError::new_err(stream_error_message(stage, status, message.as_deref()));
    if let Some(message) = message {
        error.set_cause(py, Some(PyRuntimeError::new_err(message)));
    }
    error
}

/// Keep the original producer error as __cause__, but put its first non-empty line in
/// the top-level exception too: schedulers and logs often print only str(exc).
/// No producer message (or an entirely blank message) preserves the old error text.
fn stream_error_message(stage: &str, status: i32, producer_message: Option<&str>) -> String {
    let prefix = format!("Arrow stream {stage} failed (error code {status})");
    match producer_message
        .and_then(|message| message.lines().map(str::trim).find(|line| !line.is_empty()))
    {
        Some(first_line) => format!("{prefix}: {first_line}"),
        None => prefix,
    }
}

fn check_stream_config(config: Option<&PyProfilerConfig>) -> PyResult<()> {
    if let Some(config) = config
        && (config.memory_limit_mb.is_some()
            || config.format_override.is_some()
            || config.csv_delimiter.is_some()
            || config.csv_flexible.is_some()
            || config.csv_skip_lines.is_some()
            || config.stop_condition.is_some()
            || config.on_progress.is_some()
            || config.progress_interval_ms.is_some()
            || config.json_error_policy != dataprof::JsonErrorPolicy::Skip)
    {
        return Err(PyValueError::new_err(
            "Arrow streams cannot apply file/transport controls; use max_rows for a row cap",
        ));
    }
    Ok(())
}

fn build_stream_batch_input(schema: &SchemaRef, start: std::time::Instant) -> PyResult<BatchInput> {
    let names: Vec<_> = schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    dataprof::validate_unique_column_names(&names, "Arrow stream schema")
        .map_err(|error| analysis_error_to_py(&error))?;
    let fields = schema.fields();
    let mut input = BatchInput::new(Arc::new(Schema::new(
        fields
            .iter()
            .map(|field| Arc::new(dataprof_parquet::relax_field_nullability(field)))
            .collect::<Vec<_>>(),
    )));
    input.started = start;
    input.native_types = Some(
        fields
            .iter()
            .map(|field| {
                Some(NativeType::new(
                    NativeType::ARROW,
                    dataprof_parquet::arrow_type_name(field),
                ))
            })
            .collect(),
    );
    Ok(input)
}

fn stream_data_source(name: String) -> DataSource {
    DataSource::Stream {
        topic: name,
        batch_id: "all".to_string(),
        partition: None,
        consumer_group: None,
        source_system: Some(StreamSourceSystem::Custom("arrow_c_stream".to_string())),
        // The stream's schema lists every column before the first batch,
        // so a capped read still declares them (#1230).
        format: Some(FileFormat::Arrow),
        session_id: None,
        first_record_at: None,
        last_record_at: None,
        csv_metadata: None,
    }
}

pub(crate) fn profile_stream(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    name: String,
    max_rows: Option<usize>,
    config: Option<&PyProfilerConfig>,
) -> PyResult<PyProfileReport> {
    let start = std::time::Instant::now();
    check_stream_config(config)?;
    // decode-audit: no-data — absent configuration selects the default options.
    let profiler = config.cloned().unwrap_or_default().batch_profiler(max_rows);
    // Before the import, which consumes a one-shot stream.
    profiler
        .check_batch_options()
        .map_err(|error| analysis_error_to_py(&error))?;
    let stream = ImportedStream::new(source)?;
    let input = build_stream_batch_input(&stream.schema, start)?;
    profiler
        .analyze_batch_source(input, StreamSource { py, stream }, |_, _| {
            stream_data_source(name)
        })
        .map(PyProfileReport::new)
        .map_err(|fault| fault.0)
}

/// Profile an iterable of Arrow C Stream or Arrow C Array objects as one stream.
///
/// The first item establishes the schema. The Python GIL is taken only around
/// each `next()` call and PyCapsule export, never while reading C stream
/// callbacks or profiling a batch (#1132, #1618).
#[pyfunction]
#[pyo3(signature = (iterable, name = "arrow_stream".to_string(), max_rows = None, config = None, *, null_values=None))]
pub fn profile_arrow_iterable(
    py: Python<'_>,
    iterable: &Bound<'_, PyAny>,
    name: String,
    max_rows: Option<usize>,
    config: Option<PyProfilerConfig>,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<PyProfileReport> {
    let start = std::time::Instant::now();
    let config = PyProfilerConfig::resolve(config, null_values)?;
    check_stream_config(Some(&config))?;
    let profiler = config.batch_profiler(max_rows);
    // Validate options before creating or advancing the iterator.
    profiler
        .check_batch_options()
        .map_err(|error| analysis_error_to_py(&error))?;
    let iter = iterable.try_iter()?.unbind();

    py.detach(|| {
        let first = Python::attach(|py| pull_next_item_from_iter(py, &iter, 0, None))?;
        let Some(first) = first else {
            return Err(PyValueError::new_err(
                "Cannot profile an empty Arrow iterable: no item to read a schema from.",
            ));
        };
        let (schema, active, input, pandas_native_types) = match first {
            ExportedItem::PandasFrame(frame) => {
                let schema = frame.declared_schema();
                let native_types = frame.native_types.clone();
                let mut input = build_stream_batch_input(&schema, start)?;
                input.native_types = Some(native_types.clone());
                (
                    schema,
                    ActiveItem::PandasFrame(frame.into_batches()),
                    input,
                    Some(native_types),
                )
            }
            other => {
                let (schema, active) = open_exported_item_detached(other, 0)?;
                let input = build_stream_batch_input(&schema, start)?;
                (schema, active, input, None)
            }
        };
        let source = IterableStreamSource {
            iter: &iter,
            schema,
            pandas_native_types,
            current: active,
            next_item_index: 1,
            exhausted: false,
        };
        profiler
            .analyze_batch_source(input, source, |_, _| stream_data_source(name))
            .map(PyProfileReport::new)
            .map_err(|fault| fault.0)
    })
}

enum ExportedItem {
    Stream(FFI_ArrowArrayStream),
    Array {
        schema: FFI_ArrowSchema,
        array: FFI_ArrowArray,
    },
    PandasFrame(ImportedFrame),
}

enum ActiveItem {
    Stream {
        stream: FFI_ArrowArrayStream,
        relaxed_data_type: DataType,
    },
    Array {
        array: Option<FFI_ArrowArray>,
        relaxed_data_type: DataType,
    },
    PandasFrame(FrameBatches),
    Empty,
}

fn py_type_qualname(item: &Bound<'_, PyAny>) -> String {
    let ty = item.get_type();
    // decode-audit: no-data — fallback type label for an error message.
    let module = ty
        .getattr("__module__")
        .ok()
        .and_then(|m| m.extract::<String>().ok())
        .unwrap_or_default();
    // decode-audit: no-data — fallback type label for an error message.
    let qualname = ty
        .getattr("__qualname__")
        .ok()
        .and_then(|q| q.extract::<String>().ok())
        .or_else(|| ty.name().ok().map(|n| n.to_string()))
        .unwrap_or_else(|| "unknown".to_string());
    if module.is_empty() {
        qualname
    } else {
        format!("{module}.{qualname}")
    }
}

/// Pull the next item from the Python iterator and export its C Data Interface
/// capsule(s) (or convert a pandas DataFrame via `convert_pandas_to_batches`)
/// while attached to the GIL. No Arrow stream batch data is read or validated
/// under the GIL.
fn pull_next_item_from_iter(
    py: Python<'_>,
    iter: &Py<PyIterator>,
    item_index: usize,
    expect_pandas_frame: Option<bool>,
) -> PyResult<Option<ExportedItem>> {
    py.check_signals()?;
    let mut bound_iter = iter.bind(py).clone();
    let Some(item) = bound_iter.next().transpose()? else {
        return Ok(None);
    };
    let is_pandas = is_pandas_frame_item(&item)?;
    match expect_pandas_frame {
        Some(true) => {
            if is_pandas {
                let frame = convert_pandas_to_batches(py, &item)?;
                drop(item);
                return Ok(Some(ExportedItem::PandasFrame(frame)));
            }
            let type_name = py_type_qualname(&item);
            return Err(PyTypeError::new_err(format!(
                "An iterable of pandas DataFrames must yield pandas DataFrames. \
                 Found {type_name} at item {item_index}."
            )));
        }
        Some(false) if is_pandas => {
            let type_name = py_type_qualname(&item);
            return Err(PyTypeError::new_err(format!(
                "Cannot mix Arrow items with a pandas DataFrame at item {item_index} ({type_name}). \
                 Convert the DataFrame to Arrow first or profile an iterable of pandas DataFrames."
            )));
        }
        None if is_pandas => {
            let frame = convert_pandas_to_batches(py, &item)?;
            drop(item);
            return Ok(Some(ExportedItem::PandasFrame(frame)));
        }
        _ => {}
    }
    if item.hasattr("__arrow_c_array__")? {
        let result = item.call_method1("__arrow_c_array__", (py.None(),))?;
        let (schema_capsule, array_capsule): (Bound<'_, PyAny>, Bound<'_, PyAny>) =
            result.extract()?;
        let schema_cap: &Bound<'_, PyCapsule> = schema_capsule
            .cast()
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule for schema"))?;
        let array_cap: &Bound<'_, PyCapsule> = array_capsule
            .cast()
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule for array"))?;
        let ffi_schema_ptr = schema_cap
            .pointer_checked(Some(c"arrow_schema"))
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule named \"arrow_schema\""))?
            .as_ptr()
            .cast::<FFI_ArrowSchema>();
        let ffi_array_ptr = array_cap
            .pointer_checked(Some(c"arrow_array"))
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule named \"arrow_array\""))?
            .as_ptr()
            .cast::<FFI_ArrowArray>();
        // SAFETY: both capsules were validated by name; `from_raw` moves ownership
        // out of both capsules with no panicking code between them.
        let (schema, array) = unsafe {
            let array = FFI_ArrowArray::from_raw(ffi_array_ptr);
            let schema = FFI_ArrowSchema::from_raw(ffi_schema_ptr);
            (schema, array)
        };
        Ok(Some(ExportedItem::Array { schema, array }))
    } else if item.hasattr("__arrow_c_stream__")? {
        let capsule = item.call_method0("__arrow_c_stream__")?;
        let capsule = capsule.cast::<PyCapsule>()?;
        let pointer = capsule
            .pointer_checked(Some(c"arrow_array_stream"))
            .map_err(|_| PyTypeError::new_err("Expected PyCapsule named 'arrow_array_stream'"))?;
        // SAFETY: the named capsule contains an FFI_ArrowArrayStream. Wrapping in
        // `DetachedStream` guarantees detached release if validation below fails
        // while the GIL is held.
        let stream = DetachedStream::new(unsafe {
            FFI_ArrowArrayStream::from_raw(pointer.as_ptr().cast::<FFI_ArrowArrayStream>())
        });
        if stream.get().release().is_none() {
            return Err(PyValueError::new_err(format!(
                "Arrow stream at item {item_index} was already consumed or released"
            )));
        }
        if stream.get().get_schema().is_none() {
            return Err(PyTypeError::new_err(format!(
                "Arrow stream at item {item_index} is missing its get_schema callback"
            )));
        }
        if stream.get().get_next().is_none() {
            return Err(PyTypeError::new_err(format!(
                "Arrow stream at item {item_index} is missing its get_next callback"
            )));
        }
        Ok(Some(ExportedItem::Stream(stream.into_inner())))
    } else {
        let type_name = py_type_qualname(&item);
        // The first item decides whether the source is an Arrow iterable at
        // all, so name every accepted input there, and what a source of row
        // dicts can become without loading a whole dataset by accident.
        let hint = if item_index > 0 {
            ""
        } else if item.is_instance_of::<pyo3::types::PyDict>() {
            " For row dicts, pass list(rows); for a Hugging Face dataset, pass \
             ds.with_format(\"arrow\").iter(batch_size=1000) to stream it."
        } else {
            " Other accepted sources: a file path (str/Path), a pandas or polars DataFrame, \
             an object implementing the Arrow PyCapsule protocol, dict/list-of-dicts, or \
             bytes/BytesIO with format=."
        };
        Err(PyTypeError::new_err(format!(
            "An Arrow iterable source must yield objects implementing __arrow_c_stream__ or \
             __arrow_c_array__. Found {type_name} at item {item_index}.{hint}"
        )))
    }
}

/// Read an exported item's schema while detached from the GIL.
fn open_exported_item_detached(
    exported: ExportedItem,
    item_index: usize,
) -> PyResult<(SchemaRef, ActiveItem)> {
    match exported {
        ExportedItem::Stream(mut stream) => {
            let get_schema = stream
                .get_schema()
                .expect("validated stream get_schema callback");
            let mut ffi_schema = FFI_ArrowSchema::empty();
            // SAFETY: `get_schema` belongs to the owned live `stream`, and
            // `ffi_schema` is an initialized empty FFI struct.
            let status = unsafe { get_schema(&mut stream, &mut ffi_schema) };
            if status != 0 {
                return Err(stream_error_detached(&mut stream, "schema", status));
            }
            if ffi_schema.format() != "+s" {
                return Err(PyTypeError::new_err(format!(
                    "Arrow iterable item {item_index} must expose a record-batch schema, got format {:?}",
                    ffi_schema.format()
                )));
            }
            let schema = Schema::try_from(&ffi_schema).map_err(|error| {
                arrow_error_to_py(
                    error,
                    &format!(
                        "Arrow iterable item {item_index} must expose a record-batch schema: "
                    ),
                )
            })?;
            let schema = Arc::new(schema);
            let relaxed_data_type = dataprof_parquet::relax_data_type_nullability(
                &DataType::Struct(schema.fields().clone()),
            );
            Ok((
                schema,
                ActiveItem::Stream {
                    stream,
                    relaxed_data_type,
                },
            ))
        }
        ExportedItem::Array { schema, array } => {
            let declared_type = DataType::try_from(&schema).map_err(|error| {
                arrow_error_to_py(
                    error,
                    &format!("Arrow iterable item {item_index} schema import failed: "),
                )
            })?;
            let DataType::Struct(declared_fields) = declared_type else {
                return Err(PyTypeError::new_err(format!(
                    "Arrow iterable item {item_index} must expose a struct-typed array (a record batch), got {declared_type}"
                )));
            };
            let schema = Arc::new(Schema::new(declared_fields));
            let relaxed_data_type = dataprof_parquet::relax_data_type_nullability(
                &DataType::Struct(schema.fields().clone()),
            );
            Ok((
                schema,
                ActiveItem::Array {
                    array: Some(array),
                    relaxed_data_type,
                },
            ))
        }
        ExportedItem::PandasFrame(frame) => {
            let schema = frame.declared_schema();
            Ok((schema, ActiveItem::PandasFrame(frame.into_batches())))
        }
    }
}

/// Pull the next batch from an open `FFI_ArrowArrayStream` while detached from the GIL.
fn next_stream_batch_detached(
    stream: &mut FFI_ArrowArrayStream,
    relaxed_data_type: &DataType,
    remaining: Option<usize>,
) -> PyResult<Option<SourceBatch>> {
    let mut array = FFI_ArrowArray::empty();
    let get_next = stream.get_next().expect("validated stream callback");
    // SAFETY: `get_next` was read from `stream`, which is owned and live,
    // and `array` is a valid empty output slot.
    let status = unsafe { get_next(stream, &mut array) };
    if status != 0 {
        return Err(stream_error_detached(stream, "batch", status));
    }
    if array.is_released() {
        return Ok(None);
    }
    import_ffi_array_to_batch(array, relaxed_data_type.clone(), remaining).map(Some)
}

/// Copy the C stream error while detached, then attach briefly to build the `PyErr`.
fn stream_error_detached(stream: &mut FFI_ArrowArrayStream, stage: &str, status: i32) -> PyErr {
    let message = stream.get_last_error().and_then(|callback| {
        // SAFETY: callback belongs to the live stream; the returned string
        // is borrowed only until the next callback and copied immediately.
        let pointer = unsafe { callback(stream) };
        if pointer.is_null() {
            None
        } else {
            Some(
                unsafe { CStr::from_ptr(pointer) }
                    .to_string_lossy()
                    .into_owned(),
            )
        }
    });
    let error = PyRuntimeError::new_err(stream_error_message(stage, status, message.as_deref()));
    if let Some(message) = message {
        Python::attach(|py| error.set_cause(py, Some(PyRuntimeError::new_err(message))));
    }
    error
}

fn same_field_type(expected: &DataType, actual: &DataType) -> bool {
    expected == actual
        || dataprof_parquet::relax_data_type_nullability(expected)
            .equals_datatype(&dataprof_parquet::relax_data_type_nullability(actual))
}

/// What a caller can do when the items of an iterable disagree on their schema:
/// pages built from JSON often differ by an all-null column, int versus float,
/// or a key one page lacks.
const ITEM_SCHEMA_HINT: &str = "Every item must have item 0's schema. For pages that differ by an \
    all-null column, int versus float, or a missing key, combine them first with \
    pa.concat_tables(pages, promote_options=\"permissive\"), wrapping each RecordBatch page in \
    pa.Table.from_batches([page]); a cast to one schema cannot add a missing key";

/// What a caller can do when chunks of a pandas DataFrame iterable disagree on
/// their columns or dtypes.
const FRAME_ITEM_SCHEMA_HINT: &str = "Every frame must have item 0's columns and dtypes. \
    Set dtype= when reading (for example pd.read_csv(..., dtype=...)) or cast each frame with \
    .astype(...) before profiling";

/// A later frame holds item 0's columns in another order.
const FRAME_ORDER_HINT: &str = "The frame has item 0's columns in another order; select them \
    in item 0's order before profiling, for example frame[first_frame.columns]";

/// A later frame has item 0's columns and pandas dtypes, yet its values convert
/// to another Arrow type: an all-null chunk, or a categorical whose chunk has
/// more categories. Setting the same dtype again cannot help.
const FRAME_VALUES_HINT: &str = "The frame has item 0's pandas dtypes, but its values convert to \
    another Arrow type (an all-null chunk, or a category column with another set of categories). \
    Read the column as text with dtype=\"string\", or give it one pd.CategoricalDtype(categories=[...]) \
    for every chunk";

/// The hint for a frame whose schema differs from item 0's.
fn frame_schema_hint(expected: &Schema, actual: &Schema) -> &'static str {
    let names = |schema: &Schema| {
        schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>()
    };
    let (want, got) = (names(expected), names(actual));
    if want == got {
        return FRAME_VALUES_HINT;
    }
    let (mut want_sorted, mut got_sorted) = (want, got);
    want_sorted.sort();
    got_sorted.sort();
    if want_sorted == got_sorted {
        FRAME_ORDER_HINT
    } else {
        FRAME_ITEM_SCHEMA_HINT
    }
}

/// Check that a later pandas frame's dtypes match item 0's dtypes for columns
/// sharing the same position and name. Column name or count differences are
/// left to [`validate_item_schema`].
pub(crate) fn validate_pandas_frame_dtypes(
    expected_schema: &Schema,
    expected_native_types: &[Option<NativeType>],
    actual_schema: &Schema,
    actual_native_types: &[Option<NativeType>],
    item_index: usize,
) -> Result<(), String> {
    let common = expected_schema
        .fields()
        .len()
        .min(actual_schema.fields().len());
    for col in 0..common {
        let want_field = expected_schema.field(col);
        let got_field = actual_schema.field(col);
        if want_field.name() != got_field.name() {
            return Ok(());
        }
        let want_dtype = expected_native_types
            .get(col)
            .and_then(|nt| nt.as_ref())
            .map(|nt| nt.name.as_str());
        let got_dtype = actual_native_types
            .get(col)
            .and_then(|nt| nt.as_ref())
            .map(|nt| nt.name.as_str());
        if want_dtype != got_dtype {
            let want_label = want_dtype.unwrap_or("unknown");
            let got_label = got_dtype.unwrap_or("unknown");
            return Err(format!(
                "Pandas frame iterable item {item_index} dtype differs from item 0 at column '{}' \
                 (index {col}): got {got_label}, expected {want_label}. Set dtype= when reading \
                 (for example pd.read_csv(..., dtype=...)) or cast each frame with .astype(...) \
                 so every chunk shares item 0's dtypes.",
                want_field.name(),
            ));
        }
    }
    Ok(())
}

/// Check that a later iterable item's schema matches item 0's schema under the
/// same type and nullability rules as the batch route.
pub(crate) fn validate_item_schema(
    expected: &Schema,
    actual: &Schema,
    item_index: usize,
) -> Result<(), String> {
    let common = expected.fields().len().min(actual.fields().len());
    for col in 0..common {
        let want = expected.field(col);
        let got = actual.field(col);
        if want.name() != got.name() {
            return Err(format!(
                "Arrow iterable item {item_index} schema differs from item 0 at column {col}: \
                 got '{}' ({}), expected '{}' ({})",
                got.name(),
                got.data_type(),
                want.name(),
                want.data_type(),
            ));
        }
        if !same_field_type(want.data_type(), got.data_type()) {
            return Err(format!(
                "Arrow iterable item {item_index} schema differs from item 0 at column '{}' (index {col}): \
                 got {}, expected {}",
                want.name(),
                got.data_type(),
                want.data_type(),
            ));
        }
    }
    if actual.fields().len() != expected.fields().len() {
        let first_diff = if actual.fields().len() > expected.fields().len() {
            actual.field(common).name().as_str()
        } else {
            expected.field(common).name().as_str()
        };
        return Err(format!(
            "Arrow iterable item {item_index} schema differs from item 0: \
             got {} columns, expected {} (first differing column '{}')",
            actual.fields().len(),
            expected.fields().len(),
            first_diff,
        ));
    }
    Ok(())
}

struct IterableStreamSource<'a> {
    iter: &'a Py<PyIterator>,
    schema: SchemaRef,
    /// Declared pandas dtypes from frame 0 when the iterable yields pandas DataFrames.
    pandas_native_types: Option<Vec<Option<NativeType>>>,
    current: ActiveItem,
    next_item_index: usize,
    exhausted: bool,
}

impl BatchSource for IterableStreamSource<'_> {
    type Error = BatchFault;

    fn pull(&mut self, remaining: Option<usize>) -> Result<Option<SourceBatch>, BatchFault> {
        if remaining == Some(0) {
            return Ok(None);
        }
        Python::attach(|py| py.check_signals())?;
        loop {
            match &mut self.current {
                ActiveItem::Array {
                    array,
                    relaxed_data_type,
                } => {
                    if let Some(ffi_array) = array.take() {
                        let data_type = relaxed_data_type.clone();
                        self.current = ActiveItem::Empty;
                        return Ok(Some(import_ffi_array_to_batch(
                            ffi_array, data_type, remaining,
                        )?));
                    }
                    self.current = ActiveItem::Empty;
                }
                ActiveItem::Stream {
                    stream,
                    relaxed_data_type,
                } => {
                    if let Some(batch) =
                        next_stream_batch_detached(stream, relaxed_data_type, remaining)?
                    {
                        return Ok(Some(batch));
                    }
                    self.current = ActiveItem::Empty;
                }
                ActiveItem::PandasFrame(batches) => {
                    if let Some(batch) = batches.next_batch() {
                        return Ok(Some(batch));
                    }
                    self.current = ActiveItem::Empty;
                }
                ActiveItem::Empty => {
                    if self.exhausted {
                        return Ok(None);
                    }
                    let item_index = self.next_item_index;
                    let expect_pandas = self.pandas_native_types.is_some();
                    let exported = Python::attach(|py| {
                        pull_next_item_from_iter(py, self.iter, item_index, Some(expect_pandas))
                    })?;
                    let Some(exported) = exported else {
                        self.exhausted = true;
                        return Ok(None);
                    };
                    self.next_item_index += 1;
                    match exported {
                        ExportedItem::PandasFrame(frame) => {
                            let item_schema = frame.declared_schema();
                            if let Some(expected_native_types) = &self.pandas_native_types
                                && let Err(message) = validate_pandas_frame_dtypes(
                                    &self.schema,
                                    expected_native_types,
                                    &item_schema,
                                    &frame.native_types,
                                    item_index,
                                )
                            {
                                drop(frame);
                                return Err(PyValueError::new_err(message).into());
                            }
                            if let Err(message) =
                                validate_item_schema(&self.schema, &item_schema, item_index)
                            {
                                let hint = frame_schema_hint(&self.schema, &item_schema);
                                drop(frame);
                                return Err(
                                    PyValueError::new_err(format!("{message}. {hint}")).into()
                                );
                            }
                            self.current = ActiveItem::PandasFrame(frame.into_batches());
                        }
                        other => {
                            let (item_schema, active) =
                                open_exported_item_detached(other, item_index)?;
                            if let Err(message) =
                                validate_item_schema(&self.schema, &item_schema, item_index)
                            {
                                drop(active);
                                return Err(PyValueError::new_err(format!(
                                    "{message}. {ITEM_SCHEMA_HINT}"
                                ))
                                .into());
                            }
                            self.current = active;
                        }
                    }
                }
            }
        }
    }

    fn check_batch(&self, batch: &RecordBatch) -> Result<(), BatchFault> {
        if self.pandas_native_types.is_some() {
            for column in batch.columns() {
                validate_imported_array(&column.to_data())?;
            }
        }
        Ok(())
    }

    fn stage_error(&self, stage: BatchStage, error: DataProfilerError) -> BatchFault {
        let context = match stage {
            BatchStage::Analyze => "Analysis failed: ",
            BatchStage::Mask => "Arrow struct array cannot be profiled: ",
            BatchStage::Project => "",
        };
        arrow_error_to_py(error, context).into()
    }
}

struct StreamSource<'py> {
    py: Python<'py>,
    stream: ImportedStream,
}

impl BatchSource for StreamSource<'_> {
    type Error = BatchFault;

    fn pull(&mut self, remaining: Option<usize>) -> Result<Option<SourceBatch>, BatchFault> {
        self.py.check_signals()?;
        Ok(self.stream.next(self.py, remaining)?)
    }

    fn stage_error(&self, stage: BatchStage, error: DataProfilerError) -> BatchFault {
        let context = match stage {
            BatchStage::Analyze => "Analysis failed: ",
            BatchStage::Mask => "Arrow struct array cannot be profiled: ",
            BatchStage::Project => "",
        };
        arrow_error_to_py(error, context).into()
    }
}

#[cfg(test)]
mod error_message_tests {
    use super::stream_error_message;

    #[test]
    fn stream_error_without_producer_message_preserves_original_text() {
        let expected = "Arrow stream batch failed (error code 5)";
        assert_eq!(stream_error_message("batch", 5, None), expected);
        assert_eq!(stream_error_message("batch", 5, Some("")), expected);
        assert_eq!(
            stream_error_message("batch", 5, Some("\n \t\r\n")),
            expected
        );
    }

    #[test]
    fn stream_error_includes_only_first_nonempty_line_of_producer_message() {
        assert_eq!(
            stream_error_message(
                "batch",
                5,
                Some("IOError: connection reset by peer\ntraceback: private detail")
            ),
            "Arrow stream batch failed (error code 5): IOError: connection reset by peer"
        );
        assert_eq!(
            stream_error_message("schema", 22, Some("permission denied\r\nsecond line")),
            "Arrow stream schema failed (error code 22): permission denied"
        );
        assert_eq!(
            stream_error_message("batch", 5, Some("\nnext line")),
            "Arrow stream batch failed (error code 5): next line"
        );
        assert_eq!(
            stream_error_message(
                "schema",
                22,
                Some(" \r\n\t\n permission denied \r\nsecond line")
            ),
            "Arrow stream schema failed (error code 22): permission denied"
        );
    }
}

#[cfg(test)]
mod iterable_schema_tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};

    use super::validate_item_schema;

    #[test]
    fn identical_and_top_level_nullability_relaxed_schemas_match() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("city", DataType::Utf8, true),
        ]);
        let actual = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, false),
        ]);
        assert!(validate_item_schema(&expected, &actual, 1).is_ok());
    }

    #[test]
    fn column_name_mismatch_reports_item_index_and_first_differing_column() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, true),
        ]);
        let actual = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("town", DataType::Utf8, true),
        ]);
        let err = validate_item_schema(&expected, &actual, 2).unwrap_err();
        assert!(err.contains("item 2"), "{err}");
        assert!(err.contains("town"), "{err}");
        assert!(err.contains("city"), "{err}");
    }

    #[test]
    fn column_type_mismatch_reports_item_index_and_column_name() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount", DataType::Float64, true),
        ]);
        let actual = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount", DataType::Utf8, true),
        ]);
        let err = validate_item_schema(&expected, &actual, 3).unwrap_err();
        assert!(err.contains("item 3"), "{err}");
        assert!(err.contains("amount"), "{err}");
        assert!(err.contains("Utf8"), "{err}");
        assert!(err.contains("Float64"), "{err}");
    }

    #[test]
    fn column_count_mismatch_names_extra_or_missing_column() {
        let expected = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, true),
        ]);
        let extra = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, true),
            Field::new("extra", DataType::Boolean, true),
        ]);
        let err = validate_item_schema(&expected, &extra, 1).unwrap_err();
        assert!(err.contains("item 1"), "{err}");
        assert!(err.contains("extra"), "{err}");

        let missing = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let err = validate_item_schema(&expected, &missing, 4).unwrap_err();
        assert!(err.contains("item 4"), "{err}");
        assert!(err.contains("city"), "{err}");
    }

    #[test]
    fn map_key_nullability_difference_is_rejected() {
        let map_with_key_nullability = |nullable| {
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(
                        vec![
                            Arc::new(Field::new("key", DataType::Utf8, nullable)),
                            Arc::new(Field::new("value", DataType::Int64, true)),
                        ]
                        .into(),
                    ),
                    false,
                )),
                false,
            )
        };
        let expected = Schema::new(vec![Field::new(
            "meta",
            map_with_key_nullability(false),
            true,
        )]);
        let actual = Schema::new(vec![Field::new(
            "meta",
            map_with_key_nullability(true),
            true,
        )]);
        let err = validate_item_schema(&expected, &actual, 1).unwrap_err();
        assert!(err.contains("item 1"), "{err}");
        assert!(err.contains("meta"), "{err}");
    }

    #[test]
    fn pandas_dtype_mismatch_names_column_both_dtypes_and_fix() {
        use dataprof::NativeType;

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("amount", DataType::Utf8, true),
        ]);
        let want = vec![
            Some(NativeType::new(NativeType::PANDAS, "int64")),
            Some(NativeType::new(NativeType::PANDAS, "object")),
        ];
        let same = vec![
            Some(NativeType::new(NativeType::PANDAS, "int64")),
            Some(NativeType::new(NativeType::PANDAS, "object")),
        ];
        assert!(super::validate_pandas_frame_dtypes(&schema, &want, &schema, &same, 1).is_ok());

        // Same Arrow type (Int64) but nullable pandas dtype (Int64 vs int64).
        let nullable_diff = vec![
            Some(NativeType::new(NativeType::PANDAS, "Int64")),
            Some(NativeType::new(NativeType::PANDAS, "object")),
        ];
        let err = super::validate_pandas_frame_dtypes(&schema, &want, &schema, &nullable_diff, 2)
            .unwrap_err();
        assert!(err.contains("item 2"), "{err}");
        assert!(err.contains("'id'"), "{err}");
        assert!(err.contains("Int64"), "{err}");
        assert!(err.contains("int64"), "{err}");
        assert!(err.contains("dtype="), "{err}");
        assert!(err.contains("astype"), "{err}");

        // Column name mismatch is deferred to validate_item_schema.
        let renamed = Schema::new(vec![
            Field::new("user_id", DataType::Int64, true),
            Field::new("amount", DataType::Utf8, true),
        ]);
        assert!(
            super::validate_pandas_frame_dtypes(&schema, &want, &renamed, &nullable_diff, 1)
                .is_ok()
        );
    }
}
