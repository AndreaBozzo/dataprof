//! Incremental, owning import of one-shot Arrow C Stream producers.
//!
//! Drive the callbacks directly: arrow-rs's `ArrowArrayStreamReader` panics on a
//! producer that omits `get_schema` or `get_next`, folds the producer's message
//! into one error string instead of a cause, and drops the struct-level null
//! mask rather than propagating it to child columns. All three are valid inputs
//! that must stay catchable or faithful on the Python side, with the producer
//! cause intact.
//!
//! The capsule holds a C Data Interface `ArrowArrayStream`, so that is what is
//! declared below; its layout is fixed by the spec, not by arrow-rs. arrow 60.0
//! cannot supply the struct instead: apache/arrow-rs#10431 made
//! `FFI_ArrowArrayStream`'s callback fields private and added getters only for
//! `release` and `private_data`, leaving a consumer no way to reach the three
//! callbacks it has to drive. apache/arrow-rs#11125 adds those getters, but it
//! merged three days after 60.0.0 was cut. Delete this struct and read the
//! callbacks off `FFI_ArrowArrayStream` once the arrow release carrying it
//! lands.
#![allow(unsafe_code)]

use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::Arc;

use arrow::array::{RecordBatch, StructArray};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use dataprof::{DataSource, ExecutionMetadata, MetricPack, NativeType, TruncationReason};
use dataprof_core::{FileFormat, StreamSourceSystem};
use dataprof_parquet::record_batch_analyzer::RecordBatchAnalyzer;
use dataprof_runtime::ReportAssembler;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use crate::config::PyProfilerConfig;
use crate::errors::{analysis_error_to_py, arrow_error_to_py};
use crate::types::PyProfileReport;

/// The C Data Interface `ArrowArrayStream`, as the capsule stores it.
///
/// Field order and types are the spec's; `#[repr(C)]` is what makes this the
/// same struct the producer wrote. A NULL `release` marks a released stream.
#[repr(C)]
struct ArrowArrayStream {
    get_schema: Option<
        unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut FFI_ArrowSchema) -> c_int,
    >,
    get_next: Option<
        unsafe extern "C" fn(stream: *mut ArrowArrayStream, out: *mut FFI_ArrowArray) -> c_int,
    >,
    get_last_error: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream) -> *const c_char>,
    release: Option<unsafe extern "C" fn(stream: *mut ArrowArrayStream)>,
    private_data: *mut c_void,
}

// SAFETY: `Python::detach` asks for `Send` only as a proxy for "holds nothing
// tied to the interpreter"; its closure runs on the calling thread. The
// stream never leaves the thread that imported it, and its callbacks are
// called one at a time, as the C interface requires.
unsafe impl Send for ArrowArrayStream {}

impl ArrowArrayStream {
    /// The all-NULL struct a moved-from producer slot is left holding.
    fn empty() -> Self {
        Self {
            get_schema: None,
            get_next: None,
            get_last_error: None,
            release: None,
            private_data: std::ptr::null_mut(),
        }
    }
}

impl Drop for ArrowArrayStream {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // Detached like every other callback: releasing a reader can wait
            // for I/O threads that need the interpreter.
            Python::attach(|py| {
                py.detach(|| {
                    // SAFETY: the callback belongs to this stream and is called
                    // once, on the struct this type owns. It NULLs `release`
                    // itself, and the capsule's copy was already emptied by the
                    // move in `new`.
                    unsafe { release(self) }
                })
            });
        }
    }
}

/// Own the moved C struct, releasing it on every success/error path. Callbacks
/// run detached from Python: a producer may wait on its own threads, and those
/// may need the interpreter (a PyArrow scanner reading through a filesystem
/// written in Python). A callback that runs Python on this thread takes the
/// GIL itself, as PyArrow's exported readers and ctypes callbacks do.
struct ImportedStream {
    stream: ArrowArrayStream,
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
        // SAFETY: the named capsule contains an ArrowArrayStream. Replacing it
        // with the empty struct moves it here and clears the original release
        // callback, so the capsule destructor cannot release it a second time.
        let mut stream = unsafe {
            std::ptr::replace(
                pointer.as_ptr().cast::<ArrowArrayStream>(),
                ArrowArrayStream::empty(),
            )
        };
        if stream.release.is_none() {
            return Err(PyValueError::new_err(
                "Arrow stream was already consumed or released",
            ));
        }
        let get_schema = stream.get_schema.ok_or_else(|| {
            PyTypeError::new_err("Arrow stream is missing its get_schema callback")
        })?;
        if stream.get_next.is_none() {
            return Err(PyTypeError::new_err(
                "Arrow stream is missing its get_next callback",
            ));
        }
        let mut schema = FFI_ArrowSchema::empty();
        // SAFETY: stream is owned and the output is an initialized empty FFI struct.
        let status = source
            .py()
            .detach(|| unsafe { get_schema(&mut stream, &mut schema) });
        if status != 0 {
            return Err(stream_error(source.py(), &mut stream, "schema", status));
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
    /// rows. The caller projects the batch, then applies the mask, so a column
    /// the selection drops is never masked (#1474).
    fn next(
        &mut self,
        py: Python<'_>,
        remaining: Option<usize>,
    ) -> PyResult<Option<(RecordBatch, Option<NullBuffer>)>> {
        let mut array = FFI_ArrowArray::empty();
        let get_next = self.stream.get_next.expect("validated stream callback");
        // SAFETY: the stream owns its callbacks and array is a valid output slot.
        let status = py.detach(|| unsafe { get_next(&mut self.stream, &mut array) });
        if status != 0 {
            return Err(stream_error(py, &mut self.stream, "batch", status));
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
            .map(Some)
            .map_err(|error| arrow_error_to_py(error, ""))
    }
}

/// The C interface carries error text, not a Python exception object. Copy it
/// before releasing the stream, retaining it as the explicit Python cause.
fn stream_error(py: Python<'_>, stream: &mut ArrowArrayStream, stage: &str, status: i32) -> PyErr {
    let message = stream.get_last_error.and_then(|callback| {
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
    // decode-audit: no-data — absent configuration selects the default metric packs.
    let options = config
        .map(PyProfilerConfig::analysis_options)
        .unwrap_or_default();
    let packs = options.effective_metric_packs();
    let include_quality = MetricPack::include_quality(packs.as_deref());
    let hints = options.semantic_hints();
    hints
        .validate_quality_usage(include_quality)
        .map_err(|error| analysis_error_to_py(&error))?;
    let max_rows =
        max_rows.or_else(|| config.and_then(|config| config.max_rows.map(|n| n as usize)));
    let mut stream = ImportedStream::new(source)?;
    let names: Vec<_> = stream
        .schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    dataprof::validate_unique_column_names(&names, "Arrow stream schema")
        .map_err(|error| analysis_error_to_py(&error))?;
    let indices = options
        .column_indices(&names)
        .map_err(|error| analysis_error_to_py(&error))?;
    let schema = match &indices {
        Some(indices) => stream
            .schema
            .project(indices)
            .map_err(|error| arrow_error_to_py(error, ""))?,
        None => stream.schema.as_ref().clone(),
    };
    for field in schema.fields() {
        reject_nested(field.data_type(), field.name())?;
    }
    hints
        .validate_names(
            &schema
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
        )
        .map_err(|error| analysis_error_to_py(&error))?;
    let relaxed_schema = Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| Arc::new(dataprof_parquet::relax_field_nullability(field)))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    );
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    analyzer
        // Null rules were validated against the source schema by
        // `column_indices`; a rule may name a column the projection drops.
        .initialize_projected_schema(&relaxed_schema)
        .map_err(|e| arrow_error_to_py(e, "Analysis failed: "))?;
    for field in schema.fields() {
        analyzer.set_native_type(
            field.name(),
            Some(NativeType::new(
                NativeType::ARROW,
                dataprof_parquet::arrow_type_name(field),
            )),
        );
    }
    let mut rows = 0usize;
    let mut capped = false;
    loop {
        if max_rows.is_some_and(|limit| rows >= limit) {
            capped = true;
            break;
        }
        let Some((mut batch, row_nulls)) = stream.next(py, max_rows.map(|limit| limit - rows))?
        else {
            break;
        };
        if let Some(indices) = &indices {
            batch = batch
                .project(indices)
                .map_err(|error| arrow_error_to_py(error, ""))?;
        }
        if let Some(row_nulls) = &row_nulls {
            batch = analyzer
                .mask_struct_parent_nulls(&batch, row_nulls)
                .map_err(|error| arrow_error_to_py(error, ""))?;
        }
        rows += batch.num_rows();
        analyzer
            .process_batch(&batch)
            .map_err(|e| arrow_error_to_py(e, "Analysis failed: "))?;
        py.check_signals()?;
    }
    let mut execution =
        ExecutionMetadata::new(rows, schema.fields().len(), start.elapsed().as_millis())
            .with_engine("columnar");
    if capped {
        execution = execution.with_truncation(TruncationReason::MaxRows(
            max_rows.expect("cap was reached") as u64,
        ));
    }
    let columns = analyzer.to_profiles_with_hints(
        !MetricPack::include_statistics(packs.as_deref()),
        !MetricPack::include_patterns(packs.as_deref()),
        options.locale(),
        hints,
    );
    let mut assembler = ReportAssembler::new(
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
        },
        execution,
    )
    .columns(columns)
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_composite_keys(
        analyzer
            .composite_key_summaries()
            .map_err(|error| analysis_error_to_py(&error))?,
    )
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_analysis_options(&options);
    if include_quality {
        assembler = assembler
            .with_quality_data(analyzer.create_sample_columns())
            .with_lexical_tallies(analyzer.lexical_tallies())
            .with_timeliness_tallies(analyzer.timeliness_tallies());
    }
    let mut report = assembler.build();
    report.struct_parent_null_columns = analyzer.into_struct_parent_null_columns();
    crate::errors::validate_report_hints(&report, hints, include_quality)?;
    Ok(PyProfileReport::new(report))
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
