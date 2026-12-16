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

use arrow::array::StructArray;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow::ffi_stream::FFI_ArrowArrayStream;
use dataprof::{
    BatchInput, BatchSource, BatchStage, DataProfilerError, DataSource, FileFormat, NativeType,
    SourceBatch,
};
use dataprof_core::StreamSourceSystem;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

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
        // SAFETY: the producer supplied a C Data Interface array described by
        // the stream schema. Ownership moves into ArrayData, which releases it
        // even if conversion/validation fails. Validate before typed access.
        let data =
            unsafe { arrow::ffi::from_ffi_and_data_type(array, self.relaxed_data_type.clone()) }
                .map_err(|error| arrow_error_to_py(error, "Arrow stream batch import failed: "))?;
        // Check structural bounds before slicing unchecked imported children.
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
        // Value validation is O(n), so only validate the requested row slice.
        data.validate_full().map_err(|error| {
            arrow_error_to_py(
                error,
                "Arrow stream batch violates the Arrow columnar spec: ",
            )
        })?;
        let array = StructArray::from(data);
        dataprof_parquet::struct_array_into_parts(&array)
            .map(|(batch, row_nulls)| Some(SourceBatch { batch, row_nulls }))
            .map_err(|error| arrow_error_to_py(error, ""))
    }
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

fn reject_nested(data_type: &DataType, name: &str) -> PyResult<()> {
    match data_type {
        DataType::Dictionary(_, values) => reject_nested(values, name),
        DataType::RunEndEncoded(_, values) => reject_nested(values.data_type(), name),
        value if value.is_nested() => Err(PyTypeError::new_err(format!(
            "Arrow stream column '{name}' has unsupported nested type {value}; select flat columns before exporting the stream"
        ))),
        _ => Ok(()),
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
    if let Some(config) = config
        && (config.memory_limit_mb.is_some()
            || config.format_override.is_some()
            || config.csv_delimiter.is_some()
            || config.csv_flexible.is_some()
            || config.stop_condition.is_some()
            || config.on_progress.is_some()
            || config.progress_interval_ms.is_some()
            || config.json_error_policy != dataprof::JsonErrorPolicy::Skip)
    {
        return Err(PyValueError::new_err(
            "Arrow streams cannot apply file/transport controls; use max_rows for a row cap",
        ));
    }
    // decode-audit: no-data — absent configuration selects the default options.
    let profiler = config.cloned().unwrap_or_default().batch_profiler(max_rows);
    // Before the import, which consumes a one-shot stream.
    profiler
        .check_batch_options()
        .map_err(|error| analysis_error_to_py(&error))?;
    let stream = ImportedStream::new(source)?;
    let names: Vec<_> = stream
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    dataprof::validate_unique_column_names(&names, "Arrow stream schema")
        .map_err(|error| analysis_error_to_py(&error))?;
    let fields = stream.schema.fields();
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
    profiler
        .analyze_batch_source(input, StreamSource { py, stream }, |_, _| {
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
        })
        .map(PyProfileReport::new)
        .map_err(|fault| fault.0)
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

    fn check_columns(&self, selected: &[usize]) -> Result<(), BatchFault> {
        for &index in selected {
            let field = self.stream.schema.field(index);
            reject_nested(field.data_type(), field.name())?;
        }
        Ok(())
    }

    fn stage_error(&self, stage: BatchStage, error: DataProfilerError) -> BatchFault {
        let context = match stage {
            BatchStage::Analyze => "Analysis failed: ",
            BatchStage::Project | BatchStage::Mask => "",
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
