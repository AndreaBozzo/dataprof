// FFI module: unsafe is required for Arrow C Data Interface PyCapsule operations.
#![allow(unsafe_code)]

//! Arrow PyCapsule Interface for zero-copy data exchange between Rust and Python.
//!
//! This module implements the Arrow C Data Interface PyCapsule protocol, enabling
//! efficient interoperability with pandas, polars, and any Arrow-compatible Python library.
//!
//! ## Ownership Semantics
//!
//! The Arrow PyCapsule Interface requires careful ownership management:
//! - **Export**: PyCapsules contain heap-allocated FFI structs with proper destructors
//!   that call the Arrow release callback if the capsule was never consumed.
//! - **Import**: Consumers must use `FFI_ArrowArray::from_raw()` which nullifies the
//!   release callback, preventing double-free when the capsule is later destroyed.
//!
//! References:
//! - [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html)
//! - [Arrow PyCapsule Interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Float64Array, RecordBatch, StringArray, UInt64Array};
use arrow::buffer::NullBuffer;
use arrow::datatypes::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, to_ffi};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict, PyType};

use dataprof::{
    ColumnProfile, ColumnStats, DataFrameLibrary, DataSource, EngineType, ExecutionMetadata,
    FileFormat, MetricPack, NativeType, TruncationReason,
};
use dataprof_parquet::record_batch_analyzer::RecordBatchAnalyzer;
use dataprof_runtime::ReportAssembler;

use super::config::PyProfilerConfig;

/// PyCapsule name for Arrow schema (null-terminated for C compatibility)
const ARROW_SCHEMA_NAME: &[u8] = b"arrow_schema\0";
/// PyCapsule name for Arrow array (null-terminated for C compatibility)
const ARROW_ARRAY_NAME: &[u8] = b"arrow_array\0";

// ============================================================================
// PyCapsule Destructors for Arrow FFI
// ============================================================================

/// Destructor for FFI_ArrowSchema PyCapsule.
///
/// Per the Arrow PyCapsule Interface spec, the destructor must call the release
/// callback if it hasn't been consumed (release is not null). This handles the
/// case where the capsule is destroyed without being imported by a consumer.
unsafe extern "C" fn pycapsule_schema_destructor(capsule: *mut pyo3::ffi::PyObject) {
    if capsule.is_null() {
        return;
    }
    // Safety: capsule is non-null and was created by PyCapsule_New with ARROW_SCHEMA_NAME
    let ptr =
        unsafe { pyo3::ffi::PyCapsule_GetPointer(capsule, ARROW_SCHEMA_NAME.as_ptr().cast()) };
    if !ptr.is_null() {
        let schema_ptr = ptr as *mut FFI_ArrowSchema;
        // Safety: schema_ptr was heap-allocated via Box::into_raw in __arrow_c_schema__
        unsafe { drop(Box::from_raw(schema_ptr)) };
    }
}

/// Destructor for FFI_ArrowArray PyCapsule.
///
/// Per the Arrow PyCapsule Interface spec, the destructor must call the release
/// callback if it hasn't been consumed (release is not null). This handles the
/// case where the capsule is destroyed without being imported by a consumer.
unsafe extern "C" fn pycapsule_array_destructor(capsule: *mut pyo3::ffi::PyObject) {
    if capsule.is_null() {
        return;
    }
    // Safety: capsule is non-null and was created by PyCapsule_New with ARROW_ARRAY_NAME
    let ptr = unsafe { pyo3::ffi::PyCapsule_GetPointer(capsule, ARROW_ARRAY_NAME.as_ptr().cast()) };
    if !ptr.is_null() {
        let array_ptr = ptr as *mut FFI_ArrowArray;
        // Safety: array_ptr was heap-allocated via Box::into_raw in __arrow_c_array__
        unsafe { drop(Box::from_raw(array_ptr)) };
    }
}

/// Python wrapper for Arrow RecordBatch with PyCapsule protocol support.
///
/// This class enables zero-copy data exchange between Rust and Python
/// by implementing the Arrow PyCapsule Interface.
#[pyclass(name = "RecordBatch")]
pub struct PyRecordBatch {
    inner: RecordBatch,
}

impl PyRecordBatch {
    /// Create from Arrow RecordBatch
    pub fn new(batch: RecordBatch) -> Self {
        Self { inner: batch }
    }

    /// Get reference to inner RecordBatch
    pub fn inner(&self) -> &RecordBatch {
        &self.inner
    }
}

#[pymethods]
impl PyRecordBatch {
    /// Number of rows in the batch
    #[getter]
    fn num_rows(&self) -> usize {
        self.inner.num_rows()
    }

    /// Number of columns in the batch
    #[getter]
    fn num_columns(&self) -> usize {
        self.inner.num_columns()
    }

    /// Column names as a list
    #[getter]
    fn column_names(&self) -> Vec<String> {
        self.inner
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Arrow PyCapsule Interface: export schema.
    ///
    /// Returns a PyCapsule containing the Arrow schema in C Data Interface format.
    /// This allows other Arrow-compatible libraries to inspect the schema.
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let schema = self.inner.schema();
        let ffi_schema = FFI_ArrowSchema::try_from(schema.as_ref())
            .map_err(|e| PyRuntimeError::new_err(format!("Failed to export schema: {}", e)))?;

        // Heap-allocate for proper ownership transfer via PyCapsule
        let schema_ptr = Box::into_raw(Box::new(ffi_schema));

        // Create PyCapsule with C destructor for Arrow ownership semantics
        // Safety: schema_ptr is valid and heap-allocated
        let capsule = unsafe {
            let cap = pyo3::ffi::PyCapsule_New(
                schema_ptr.cast(),
                ARROW_SCHEMA_NAME.as_ptr().cast(),
                Some(pycapsule_schema_destructor),
            );
            if cap.is_null() {
                // Clean up on failure
                drop(Box::from_raw(schema_ptr));
                return Err(PyRuntimeError::new_err("Failed to create schema PyCapsule"));
            }
            Bound::from_owned_ptr(py, cap)
                .cast_into::<PyCapsule>()
                .map_err(|_| PyRuntimeError::new_err("PyCapsule downcast failed"))?
        };

        Ok(capsule)
    }

    /// Arrow PyCapsule Interface: export array (struct array containing all columns).
    ///
    /// Returns a tuple of (schema_capsule, array_capsule) following the Arrow PyCapsule protocol.
    /// This enables zero-copy data transfer to pandas, polars, pyarrow, and other compatible libraries.
    ///
    /// Per the Arrow PyCapsule Interface spec:
    /// - The capsules contain heap-allocated FFI structs
    /// - Destructors call the release callback if the capsule wasn't consumed
    /// - Consumers must use the appropriate import function which nullifies the release callback
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_array__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<(Bound<'py, PyCapsule>, Bound<'py, PyCapsule>)> {
        // For now, ignore requested_schema (could implement schema negotiation later)
        let _ = requested_schema;

        // Convert RecordBatch to StructArray for FFI export
        let struct_array: arrow::array::StructArray = self.inner.clone().into();
        let array_data = struct_array.into_data();

        // Export via FFI - this creates owned FFI structs with release callbacks
        let (ffi_array, ffi_schema) = to_ffi(&array_data)
            .map_err(|e| PyRuntimeError::new_err(format!("FFI export failed: {}", e)))?;

        // Heap-allocate for proper ownership transfer via PyCapsule
        // The PyCapsule destructor will call Box::from_raw to clean up
        let schema_ptr = Box::into_raw(Box::new(ffi_schema));
        let array_ptr = Box::into_raw(Box::new(ffi_array));

        // Create PyCapsules with C destructors for Arrow ownership semantics
        // Safety: Both pointers are valid and heap-allocated
        let schema_capsule = unsafe {
            let cap = pyo3::ffi::PyCapsule_New(
                schema_ptr.cast(),
                ARROW_SCHEMA_NAME.as_ptr().cast(),
                Some(pycapsule_schema_destructor),
            );
            if cap.is_null() {
                // Clean up both on failure
                drop(Box::from_raw(schema_ptr));
                drop(Box::from_raw(array_ptr));
                return Err(PyRuntimeError::new_err("Failed to create schema PyCapsule"));
            }
            Bound::from_owned_ptr(py, cap)
                .cast_into::<PyCapsule>()
                .map_err(|e| {
                    drop(Box::from_raw(schema_ptr));
                    drop(Box::from_raw(array_ptr));
                    PyRuntimeError::new_err(format!("Schema PyCapsule downcast failed: {}", e))
                })?
        };

        let array_capsule = unsafe {
            let cap = pyo3::ffi::PyCapsule_New(
                array_ptr.cast(),
                ARROW_ARRAY_NAME.as_ptr().cast(),
                Some(pycapsule_array_destructor),
            );
            if cap.is_null() {
                // schema_capsule will be cleaned up when it goes out of scope
                drop(Box::from_raw(array_ptr));
                return Err(PyRuntimeError::new_err("Failed to create array PyCapsule"));
            }
            Bound::from_owned_ptr(py, cap)
                .cast_into::<PyCapsule>()
                .map_err(|e| {
                    drop(Box::from_raw(array_ptr));
                    PyRuntimeError::new_err(format!("Array PyCapsule downcast failed: {}", e))
                })?
        };

        Ok((schema_capsule, array_capsule))
    }

    /// Convert to pandas DataFrame (zero-copy if pyarrow available).
    ///
    /// Requires pyarrow to be installed. Uses the PyCapsule protocol for
    /// efficient zero-copy data transfer.
    fn to_pandas<'py>(slf: &Bound<'py, Self>, py: Python<'py>) -> PyResult<Py<PyAny>> {
        // Try pyarrow first for zero-copy
        let pyarrow = py.import("pyarrow").map_err(|_| {
            PyRuntimeError::new_err(
                "pyarrow required for to_pandas(). Install with: pip install pyarrow",
            )
        })?;

        // Use PyCapsule protocol via pa.record_batch(obj) which calls __arrow_c_array__
        // This properly handles ownership transfer per the Arrow PyCapsule Interface spec
        let pa_record_batch = pyarrow.getattr("record_batch")?;
        let pa_batch = pa_record_batch.call1((slf,))?;

        // Convert to pandas
        let df = pa_batch.call_method0("to_pandas")?;
        Ok(df.into())
    }

    /// Convert to polars DataFrame (zero-copy).
    ///
    /// Requires polars to be installed. Polars natively supports the Arrow
    /// PyCapsule protocol for efficient data transfer.
    fn to_polars<'py>(slf: &Bound<'py, Self>, py: Python<'py>) -> PyResult<Py<PyAny>> {
        let polars = py.import("polars").map_err(|_| {
            PyRuntimeError::new_err(
                "polars required for to_polars(). Install with: pip install polars",
            )
        })?;

        // Use PyCapsule protocol via pyarrow
        let pyarrow = py.import("pyarrow").map_err(|_| {
            PyRuntimeError::new_err(
                "pyarrow required for to_polars(). Install with: pip install pyarrow",
            )
        })?;

        // pa.record_batch(obj) properly consumes the PyCapsule via __arrow_c_array__
        let pa_record_batch = pyarrow.getattr("record_batch")?;
        let pa_batch = pa_record_batch.call1((slf,))?;

        let pa_table = pyarrow
            .getattr("Table")?
            .call_method1("from_batches", (vec![&pa_batch],))?;

        let df = polars.call_method1("from_arrow", (pa_table,))?;
        Ok(df.into())
    }

    /// String representation
    fn __repr__(&self) -> String {
        format!(
            "RecordBatch(rows={}, columns={}, columns={:?})",
            self.inner.num_rows(),
            self.inner.num_columns(),
            self.column_names()
        )
    }
}

// ============================================================================
// Analysis Functions
// ============================================================================

/// Analyze CSV file and return results as Arrow RecordBatch.
///
/// This function profiles a CSV file and returns the column statistics
/// as an Arrow RecordBatch, enabling zero-copy transfer to pandas/polars.
#[pyfunction]
#[pyo3(signature = (path, *, null_values=None))]
pub fn analyze_csv_to_arrow(
    path: &str,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<PyRecordBatch> {
    use std::path::Path;

    let report = PyProfilerConfig::resolve(None, null_values)?
        .to_profiler()
        .engine(EngineType::Columnar)
        .format(FileFormat::Csv)
        .analyze_file(Path::new(path))
        .map_err(|e| crate::errors::analysis_error_to_py(&e))?;

    // Convert column profiles to RecordBatch
    let batch = profiles_to_record_batch(&report.column_profiles)
        .map_err(|e| PyRuntimeError::new_err(format!("Batch conversion failed: {}", e)))?;

    Ok(PyRecordBatch::new(batch))
}

/// Analyze Parquet file and return results as Arrow RecordBatch.
#[pyfunction]
#[pyo3(signature = (path, *, null_values=None))]
pub fn analyze_parquet_to_arrow(
    path: &str,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<PyRecordBatch> {
    use dataprof::{ParquetConfig, analyze_parquet_with_options};
    use std::path::Path;

    let options = PyProfilerConfig::resolve(None, null_values)?.analysis_options();
    let report = analyze_parquet_with_options(Path::new(path), &ParquetConfig::default(), &options)
        .map_err(|e| crate::errors::analysis_error_to_py(&e))?;

    let batch = profiles_to_record_batch(&report.column_profiles)
        .map_err(|e| PyRuntimeError::new_err(format!("Batch conversion failed: {}", e)))?;

    Ok(PyRecordBatch::new(batch))
}

/// Profile a pandas/polars DataFrame or Arrow C Array / C Stream producer.
///
/// This function accepts any object implementing the Arrow PyCapsule protocol,
/// including pandas DataFrames (with pyarrow), polars DataFrames, and one-shot
/// Arrow C Stream producers.
///
/// # Arguments
/// * `df` - A pandas DataFrame, polars DataFrame, or any Arrow-compatible object
/// * `name` - Optional name for identification in reports (default: "dataframe")
/// * `max_rows` - Optional maximum number of rows to analyze (None = all rows)
///
/// # Returns
/// A PyProfileReport with comprehensive data quality metrics
#[pyfunction]
#[pyo3(signature = (df, name = "dataframe".to_string(), max_rows = None, config = None, *, null_values=None))]
pub fn profile_dataframe(
    py: Python<'_>,
    df: Py<PyAny>,
    name: String,
    max_rows: Option<usize>,
    config: Option<PyProfilerConfig>,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<super::types::PyProfileReport> {
    let config = PyProfilerConfig::resolve(config, null_values)?;
    if is_stream_source(df.bind(py))? {
        return super::arrow_stream::profile_stream(py, df.bind(py), name, max_rows, Some(&config));
    }
    let start = std::time::Instant::now();

    let options = config.analysis_options();
    let resolved_packs = options.effective_metric_packs();
    let packs = resolved_packs.as_deref();
    let skip_statistics = !MetricPack::include_statistics(packs);
    let skip_patterns = !MetricPack::include_patterns(packs);
    let include_quality = MetricPack::include_quality(packs);

    // max_rows from direct param or config
    let effective_max_rows = max_rows.or_else(|| config.max_rows.map(|v| v as usize));

    // Detect source library
    let source_library = detect_dataframe_library(py, &df)?;

    // Import as a batch sequence and keep it that way, exactly as the pyarrow
    // path does: a chunked frame has more than one batch, and concatenating
    // them here would both allocate for rows the row limit is about to discard
    // and peak at roughly twice the input.
    let ImportedDataFrame {
        batches,
        container_markers,
        scalar_markers,
        native_types,
    } = convert_dataframe_to_batches(py, &df, &source_library)?;

    // Optionally limit rows before analysis
    let (batches, truncated) = limit_batches(batches, effective_max_rows);
    let available_columns = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let indices = options
        .column_indices(&available_columns)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    let column_markers = ordered_markers(container_markers, available_columns.len(), &indices);
    let column_scalars = ordered_markers(scalar_markers, available_columns.len(), &indices);
    let batches = match indices {
        Some(indices) => batches
            .into_iter()
            .map(|batch| {
                batch.project(&indices).map_err(|error| {
                    PyRuntimeError::new_err(format!("Arrow projection failed: {error}"))
                })
            })
            .collect::<PyResult<Vec<_>>>()?,
        None => batches,
    };

    let num_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    // convert_dataframe_to_batches never yields an empty sequence, and
    // limit_batches always keeps one batch for its schema.
    let num_cols = batches[0].num_columns();
    // decode-audit: no-data — absent config simply means no semantic hints.
    let semantic_hints = options.semantic_hints().clone();

    // Process using existing RecordBatchAnalyzer
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    let mut row_offset = 0;
    for (index, batch) in batches.iter().enumerate() {
        let end = row_offset + batch.num_rows();
        let batch_markers = slice_markers(&column_markers, row_offset..end);
        let batch_scalars = slice_markers(&column_scalars, row_offset..end);
        analyze_imported_batch(
            &mut analyzer,
            batch,
            &batch_markers,
            &batch_scalars,
            index == 0,
        )?;
        row_offset = end;
    }
    // Matched by the names the frame had before the column selection; a
    // column the selection dropped is not in the analyzer and is skipped.
    if let Some(native_types) = native_types {
        for (column, native_type) in available_columns.iter().zip(native_types) {
            analyzer.set_native_type(
                column,
                native_type.map(|name| NativeType::new(NativeType::PANDAS, name)),
            );
        }
    }

    let locale = options.locale();
    let column_profiles =
        analyzer.to_profiles_with_hints(skip_statistics, skip_patterns, locale, &semantic_hints);
    let sample_columns = if include_quality {
        analyzer.create_sample_columns()
    } else {
        HashMap::new()
    };

    let scan_time_ms = start.elapsed().as_millis();

    // Estimate memory usage before consuming the source library value
    let memory_bytes = estimate_memory_bytes(py, &df, &source_library);

    // Build execution metadata, marking truncation if max_rows was applied
    let mut exec = ExecutionMetadata::new(num_rows, num_cols, scan_time_ms).with_engine("columnar");
    if truncated {
        // decode-audit: impossible — truncation only happens when max_rows was set.
        exec = exec.with_truncation(TruncationReason::MaxRows(
            effective_max_rows.expect("truncation requires a maximum row limit") as u64,
        ));
    }

    // Create report with DataFrame data source
    let mut assembler = ReportAssembler::new(
        DataSource::DataFrame {
            name,
            source_library,
            row_count: num_rows,
            column_count: num_cols,
            memory_bytes,
            columns_declared: Some(true),
        },
        exec,
    )
    .columns(column_profiles)
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_composite_keys(
        analyzer
            .composite_key_summaries()
            .map_err(|error| PyValueError::new_err(error.to_string()))?,
    )
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_analysis_options(&options);

    if include_quality {
        assembler = assembler
            .with_quality_data(sample_columns)
            .with_lexical_tallies(analyzer.lexical_tallies())
            .with_timeliness_tallies(analyzer.timeliness_tallies());
    }

    let mut report = assembler.build();
    report.struct_parent_null_columns = analyzer.into_struct_parent_null_columns();
    super::errors::validate_report_hints(&report, &semantic_hints, include_quality)?;

    Ok(super::types::PyProfileReport::new(report))
}

/// Profile a PyArrow Table, RecordBatch, or Arrow C Stream producer directly.
///
/// This function is optimized for PyArrow objects and avoids the library
/// detection overhead of `profile_dataframe()`.
///
/// # Arguments
/// * `table` - A pyarrow.Table, pyarrow.RecordBatch, or `__arrow_c_stream__` producer
/// * `name` - Optional name for identification in reports (default: "arrow_table")
/// * `max_rows` - Optional maximum number of rows to analyze (None = all rows)
///
/// # Returns
/// A PyProfileReport with comprehensive data quality metrics
#[pyfunction]
#[pyo3(signature = (table, name = "arrow_table".to_string(), max_rows = None, config = None, *, null_values=None))]
pub fn profile_arrow(
    py: Python<'_>,
    table: Py<PyAny>,
    name: String,
    max_rows: Option<usize>,
    config: Option<PyProfilerConfig>,
    null_values: Option<&Bound<'_, PyAny>>,
) -> PyResult<super::types::PyProfileReport> {
    let config = PyProfilerConfig::resolve(config, null_values)?;
    if is_stream_source(table.bind(py))? {
        return super::arrow_stream::profile_stream(
            py,
            table.bind(py),
            name,
            max_rows,
            Some(&config),
        );
    }
    let start = std::time::Instant::now();

    let options = config.analysis_options();
    let resolved_packs = options.effective_metric_packs();
    let packs = resolved_packs.as_deref();
    let skip_statistics = !MetricPack::include_statistics(packs);
    let skip_patterns = !MetricPack::include_patterns(packs);
    let include_quality = MetricPack::include_quality(packs);

    // max_rows from direct param or config
    let effective_max_rows = max_rows.or_else(|| config.max_rows.map(|v| v as usize));

    let bound = table.bind(py);

    // Import as a batch sequence and keep it that way: concatenating a chunked
    // Table before the row limit is applied would allocate for rows that are
    // about to be discarded, and concat_batches peaks at roughly twice its
    // input.
    let batches = import_batches_from_pyarrow(py, bound)?;

    // Optionally limit rows before analysis
    let (batches, truncated) = limit_batches(batches, effective_max_rows);
    let available_columns = batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let batches = match options
        .column_indices(&available_columns)
        .map_err(|error| PyValueError::new_err(error.to_string()))?
    {
        Some(indices) => batches
            .into_iter()
            .map(|batch| {
                batch.project(&indices).map_err(|error| {
                    PyRuntimeError::new_err(format!("Arrow projection failed: {error}"))
                })
            })
            .collect::<PyResult<Vec<_>>>()?,
        None => batches,
    };

    let num_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    // import_batches_from_pyarrow never yields an empty sequence, and
    // limit_batches always keeps one batch for its schema.
    let num_cols = batches[0].num_columns();
    // decode-audit: no-data — absent config simply means no semantic hints.
    let semantic_hints = options.semantic_hints().clone();

    // Estimate memory from pyarrow's nbytes
    // decode-audit: no-data — memory estimate is best-effort metadata; failure
    // stays None (unknown), never a fabricated size.
    let memory_bytes: Option<u64> = bound
        .getattr("nbytes")
        .and_then(|v| v.extract::<u64>())
        .ok();

    // Process using existing RecordBatchAnalyzer
    let mut analyzer = RecordBatchAnalyzer::new().with_analysis_options(&options);
    for (index, batch) in batches.iter().enumerate() {
        analyze_imported_batch(&mut analyzer, batch, &[], &[], index == 0)?;
    }

    let locale = options.locale();
    let column_profiles =
        analyzer.to_profiles_with_hints(skip_statistics, skip_patterns, locale, &semantic_hints);
    let sample_columns = analyzer.create_sample_columns();

    let scan_time_ms = start.elapsed().as_millis();

    // Build execution metadata, marking truncation if max_rows was applied
    let mut exec = ExecutionMetadata::new(num_rows, num_cols, scan_time_ms).with_engine("columnar");
    if truncated {
        // decode-audit: impossible — truncation only happens when max_rows was set.
        exec = exec.with_truncation(TruncationReason::MaxRows(
            effective_max_rows.expect("truncation requires a maximum row limit") as u64,
        ));
    }

    let mut assembler = ReportAssembler::new(
        DataSource::DataFrame {
            name,
            source_library: DataFrameLibrary::PyArrow,
            row_count: num_rows,
            column_count: num_cols,
            memory_bytes,
            columns_declared: Some(true),
        },
        exec,
    )
    .columns(column_profiles)
    .with_row_duplicates(analyzer.row_duplicate_summary())
    .with_composite_keys(
        analyzer
            .composite_key_summaries()
            .map_err(|error| PyValueError::new_err(error.to_string()))?,
    )
    .with_row_completeness(analyzer.row_completeness_summary())
    .with_analysis_options(&options);

    if include_quality {
        assembler = assembler
            .with_quality_data(sample_columns)
            .with_lexical_tallies(analyzer.lexical_tallies())
            .with_timeliness_tallies(analyzer.timeliness_tallies());
    }

    let mut report = assembler.build();
    report.struct_parent_null_columns = analyzer.into_struct_parent_null_columns();
    super::errors::validate_report_hints(&report, &semantic_hints, include_quality)?;

    Ok(super::types::PyProfileReport::new(report))
}

// ============================================================================
// Helper Functions
// ============================================================================

/// Check whether `obj` is an instance of `pandas.DataFrame` without importing
/// pandas. Returns `None` when `pandas` is not loaded in `sys.modules`.
fn pandas_dataframe_isinstance(obj: &Bound<'_, PyAny>) -> PyResult<Option<bool>> {
    let py = obj.py();
    let modules = py.import("sys")?.getattr("modules")?;
    if let Ok(pandas) = modules.get_item("pandas")
        && let Ok(df_type) = pandas.getattr("DataFrame")
        && df_type.is_instance_of::<PyType>()
    {
        return Ok(Some(obj.is_instance(&df_type)?));
    }
    Ok(None)
}

/// Return true when `obj` is a `pandas.DataFrame` (including subclasses),
/// without importing pandas.
fn is_pandas_dataframe(obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    match pandas_dataframe_isinstance(obj)? {
        Some(is_df) => Ok(is_df),
        None => Ok(obj.get_type().name()? == "DataFrame"),
    }
}

/// Preserve the established DataFrame/Table/C Array adapters. A producer with
/// only the stream protocol needs no library-specific adapter or materialization,
/// including non-DataFrame polars/pandas objects (such as `LazyFrame.collect_batches()`).
fn is_stream_source(obj: &Bound<'_, PyAny>) -> PyResult<bool> {
    if !obj.hasattr("__arrow_c_stream__")? || obj.hasattr("__arrow_c_array__")? {
        return Ok(false);
    }
    let library = detect_dataframe_library(obj.py(), &obj.clone().unbind())?;
    match library {
        DataFrameLibrary::Pandas => Ok(!obj.hasattr("to_arrow")? && !is_pandas_dataframe(obj)?),
        DataFrameLibrary::Polars => Ok(!obj.hasattr("to_arrow")?),
        DataFrameLibrary::PyArrow => Ok(obj.get_type().name()? != "Table"),
        DataFrameLibrary::Custom(_) => Ok(true),
    }
}

/// Convert column profiles to Arrow RecordBatch for export.
fn profiles_to_record_batch(profiles: &[ColumnProfile]) -> anyhow::Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("column_name", ArrowDataType::Utf8, false),
        Field::new("data_type", ArrowDataType::Utf8, false),
        Field::new("total_count", ArrowDataType::UInt64, false),
        Field::new("null_count", ArrowDataType::UInt64, false),
        // Nullable: undefined for a zero-row column, reported as null not 0.0.
        Field::new("null_percentage", ArrowDataType::Float64, true),
        Field::new("unique_count", ArrowDataType::UInt64, true),
        Field::new("uniqueness_ratio", ArrowDataType::Float64, true),
        // Numeric stats (nullable — None for non-numeric columns)
        Field::new("min", ArrowDataType::Float64, true),
        Field::new("max", ArrowDataType::Float64, true),
        Field::new("mean", ArrowDataType::Float64, true),
        Field::new("std_dev", ArrowDataType::Float64, true),
        Field::new("variance", ArrowDataType::Float64, true),
        Field::new("median", ArrowDataType::Float64, true),
        Field::new("mode", ArrowDataType::Float64, true),
        Field::new("skewness", ArrowDataType::Float64, true),
        Field::new("kurtosis", ArrowDataType::Float64, true),
        Field::new("coefficient_of_variation", ArrowDataType::Float64, true),
        Field::new("q1", ArrowDataType::Float64, true),
        Field::new("q2", ArrowDataType::Float64, true),
        Field::new("q3", ArrowDataType::Float64, true),
        Field::new("iqr", ArrowDataType::Float64, true),
        Field::new("is_approximate", ArrowDataType::Boolean, true),
    ]));

    let names: StringArray = profiles.iter().map(|p| Some(p.name.as_str())).collect();
    let types: StringArray = profiles.iter().map(|p| Some(p.data_type.name())).collect();
    let totals: UInt64Array = profiles
        .iter()
        .map(|p| Some(p.total_count as u64))
        .collect();
    let nulls: UInt64Array = profiles.iter().map(|p| Some(p.null_count as u64)).collect();
    let null_pcts: Float64Array = profiles
        .iter()
        .map(|p| {
            // Absent (null) for a zero-row column: the ratio is undefined.
            (p.total_count > 0).then(|| (p.null_count as f64 / p.total_count as f64) * 100.0)
        })
        .collect();
    let uniques: UInt64Array = profiles
        .iter()
        .map(|p| p.unique_count.map(|u| u as u64))
        .collect();
    let unique_ratios: Float64Array = profiles
        .iter()
        .map(|p| {
            // Distinct-value ratio over non-null values in [0, 1], matching
            // `ColumnProfile.uniqueness_ratio` and the documented definition.
            p.uniqueness_ratio()
        })
        .collect();

    // Helper: extract a field from ColumnStats::Numeric, or None for non-numeric columns.
    macro_rules! numeric_field {
        ($profiles:expr, $field:ident) => {
            $profiles
                .iter()
                .map(|p| match &p.stats {
                    ColumnStats::Numeric(n) => Some(n.$field),
                    _ => None,
                })
                .collect::<Float64Array>()
        };
    }

    macro_rules! numeric_opt_field {
        ($profiles:expr, $field:ident) => {
            $profiles
                .iter()
                .map(|p| match &p.stats {
                    ColumnStats::Numeric(n) => n.$field,
                    _ => None,
                })
                .collect::<Float64Array>()
        };
    }

    let mins = numeric_field!(profiles, min);
    let maxs = numeric_field!(profiles, max);
    let means = numeric_field!(profiles, mean);
    let std_devs = numeric_opt_field!(profiles, std_dev);
    let variances = numeric_opt_field!(profiles, variance);
    let medians = numeric_opt_field!(profiles, median);
    let modes = numeric_opt_field!(profiles, mode);
    let skewnesses = numeric_opt_field!(profiles, skewness);
    let kurtoses = numeric_opt_field!(profiles, kurtosis);
    let cvs = numeric_opt_field!(profiles, coefficient_of_variation);

    let q1s: Float64Array = profiles
        .iter()
        .map(|p| match &p.stats {
            ColumnStats::Numeric(n) => n.quartiles.as_ref().map(|q| q.q1),
            _ => None,
        })
        .collect();
    let q2s: Float64Array = profiles
        .iter()
        .map(|p| match &p.stats {
            ColumnStats::Numeric(n) => n.quartiles.as_ref().map(|q| q.q2),
            _ => None,
        })
        .collect();
    let q3s: Float64Array = profiles
        .iter()
        .map(|p| match &p.stats {
            ColumnStats::Numeric(n) => n.quartiles.as_ref().map(|q| q.q3),
            _ => None,
        })
        .collect();
    let iqrs: Float64Array = profiles
        .iter()
        .map(|p| match &p.stats {
            ColumnStats::Numeric(n) => n.quartiles.as_ref().and_then(|q| q.iqr),
            _ => None,
        })
        .collect();

    let is_approx: BooleanArray = profiles
        .iter()
        .map(|p| match &p.stats {
            ColumnStats::Numeric(n) => n.is_approximate,
            _ => None,
        })
        .collect();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(names),
            Arc::new(types),
            Arc::new(totals),
            Arc::new(nulls),
            Arc::new(null_pcts),
            Arc::new(uniques),
            Arc::new(unique_ratios),
            Arc::new(mins),
            Arc::new(maxs),
            Arc::new(means),
            Arc::new(std_devs),
            Arc::new(variances),
            Arc::new(medians),
            Arc::new(modes),
            Arc::new(skewnesses),
            Arc::new(kurtoses),
            Arc::new(cvs),
            Arc::new(q1s),
            Arc::new(q2s),
            Arc::new(q3s),
            Arc::new(iqrs),
            Arc::new(is_approx),
        ],
    )
    .map_err(|e| anyhow::anyhow!("Failed to create RecordBatch: {}", e))
}

/// Detect which DataFrame library the object comes from.
fn detect_dataframe_library(py: Python<'_>, df: &Py<PyAny>) -> PyResult<DataFrameLibrary> {
    let bound = df.bind(py);
    let type_name = bound.get_type().name()?.to_string();
    // decode-audit: no-data — a type without __module__ falls through to the
    // Custom library branch below; nothing is misclassified as pandas/polars.
    let module = bound
        .get_type()
        .getattr("__module__")
        .map(|m| m.to_string())
        .unwrap_or_default();

    if module.starts_with("pandas") || (type_name == "DataFrame" && module.contains("pandas")) {
        Ok(DataFrameLibrary::Pandas)
    } else if module.starts_with("polars") {
        Ok(DataFrameLibrary::Polars)
    } else if module.starts_with("pyarrow") {
        Ok(DataFrameLibrary::PyArrow)
    } else if pandas_dataframe_isinstance(bound)? == Some(true) {
        Ok(DataFrameLibrary::Pandas)
    } else {
        Ok(DataFrameLibrary::Custom(format!(
            "{}:{}",
            module, type_name
        )))
    }
}

/// Estimate memory usage of a DataFrame using library-specific methods.
///
/// Returns None if estimation fails (non-critical).
// decode-audit: no-data — memory estimate is best-effort metadata; every
// failure below stays None (unknown), never a fabricated size.
fn estimate_memory_bytes(
    py: Python<'_>,
    df: &Py<PyAny>,
    library: &DataFrameLibrary,
) -> Option<u64> {
    let bound = df.bind(py);

    match library {
        DataFrameLibrary::Pandas => {
            // pandas: df.memory_usage().sum()
            // Note: deep=False (the default) reads only block metadata in O(1).
            // deep=True would give exact sizes for object/string columns but
            // blocks the GIL for O(n) traversal — unacceptable for large frames.
            // decode-audit: no-data — failure stays None (size unknown).
            bound
                .call_method0("memory_usage")
                .ok()
                .and_then(|usage| usage.call_method0("sum").ok())
                .and_then(|val| val.extract::<u64>().ok())
        }
        DataFrameLibrary::Polars => {
            // polars: df.estimated_size()
            // decode-audit: no-data — failure stays None (size unknown).
            bound
                .call_method0("estimated_size")
                .ok()
                .and_then(|val| val.extract::<u64>().ok())
        }
        DataFrameLibrary::PyArrow => {
            // pyarrow: table.nbytes
            // decode-audit: no-data — failure stays None (size unknown).
            bound
                .getattr("nbytes")
                .ok()
                .and_then(|val| val.extract::<u64>().ok())
        }
        DataFrameLibrary::Custom(_) => None,
    }
}

/// Apply a row limit across a batch sequence, reporting whether anything was cut.
///
/// Stops before importing rows it would only discard, so a bounded profile of a
/// large chunked Table stays bounded. The truncation flag has to be decided here
/// rather than by comparing a final row count against the limit: stopping at
/// exactly `limit` rows with batches still unread is truncation, and a row count
/// alone cannot see that.
fn limit_batches(
    batches: Vec<ImportedBatch>,
    max_rows: Option<usize>,
) -> (Vec<ImportedBatch>, bool) {
    let limit = match max_rows {
        Some(limit) => limit,
        None => return (batches, false),
    };

    let mut kept: Vec<ImportedBatch> = Vec::with_capacity(batches.len());
    let mut taken = 0usize;
    for batch in batches {
        if taken >= limit {
            // Keep an empty slice when the limit is zero, so the schema, and
            // therefore the column count, still reaches the report.
            if kept.is_empty() {
                kept.push(batch.slice(0, 0));
            }
            return (kept, true);
        }
        let remaining = limit - taken;
        if batch.num_rows() > remaining {
            kept.push(batch.slice(0, remaining));
            return (kept, true);
        }
        taken += batch.num_rows();
        kept.push(batch);
    }
    (kept, false)
}

/// An imported batch, with the null mask of the struct array it came from when
/// that struct has null rows.
///
/// The mask is applied by `analyze_imported_batch`, after the row limit and the
/// column selection, so only the rows and columns that are read are masked and
/// validated, and a column that cannot take a mask fails only when it is
/// selected (#1474). Its methods mirror `RecordBatch`'s.
struct ImportedBatch {
    batch: RecordBatch,
    /// The schema the producer declared, before nullability was relaxed so
    /// arrow-rs can validate and hold columns declared `not null` that carry
    /// nulls (#1483). Used to initialize `RecordBatchAnalyzer` so `native_type`
    /// keeps the producer's declared type.
    declared_schema: SchemaRef,
    row_nulls: Option<NullBuffer>,
}

impl ImportedBatch {
    fn new(batch: RecordBatch) -> Self {
        let declared_schema = batch.schema();
        Self {
            batch,
            declared_schema,
            row_nulls: None,
        }
    }

    fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    fn num_columns(&self) -> usize {
        self.batch.num_columns()
    }

    fn schema(&self) -> SchemaRef {
        self.batch.schema()
    }

    fn declared_schema(&self) -> &SchemaRef {
        &self.declared_schema
    }

    fn slice(&self, offset: usize, length: usize) -> Self {
        Self {
            batch: self.batch.slice(offset, length),
            declared_schema: Arc::clone(&self.declared_schema),
            row_nulls: self
                .row_nulls
                .as_ref()
                .map(|nulls| nulls.slice(offset, length)),
        }
    }

    fn project(&self, indices: &[usize]) -> Result<Self, arrow::error::ArrowError> {
        Ok(Self {
            batch: self.batch.project(indices)?,
            declared_schema: Arc::new(self.declared_schema.project(indices)?),
            row_nulls: self.row_nulls.clone(),
        })
    }

    /// The batch with the struct's null rows made null in every column.
    fn masked(&self, analyzer: &mut RecordBatchAnalyzer) -> PyResult<RecordBatch> {
        match &self.row_nulls {
            Some(row_nulls) => analyzer
                .mask_struct_parent_nulls(&self.batch, row_nulls)
                .map_err(|e| {
                    PyValueError::new_err(format!("Arrow struct array cannot be profiled: {e}"))
                }),
            None => Ok(self.batch.clone()),
        }
    }
}

struct ImportedDataFrame {
    batches: Vec<ImportedBatch>,
    /// Original column positions and full-frame row flags, before limits or
    /// projection. Only pandas columns that needed text fallback have entries.
    container_markers: HashMap<usize, Vec<bool>>,
    /// The same layout for cells that were typed scalars (see
    /// `_is_typed_scalar` in `dataprof._inputs`).
    scalar_markers: HashMap<usize, Vec<bool>>,
    /// Per Arrow column, in schema order, the type the frame declared when
    /// it is not the Arrow type (#906). `None` keeps the Arrow schema as the
    /// declaration, which it is for every library but pandas.
    native_types: Option<Vec<Option<String>>>,
}

/// Convert a DataFrame to the sequence of Arrow batches backing it.
///
/// A frame carrying several Arrow chunks yields several batches. Both library
/// paths below reach the same importer as a pyarrow Table does, because taking
/// the first batch of a chunked frame reports on a prefix of the data without
/// saying so.
fn convert_dataframe_to_batches(
    py: Python<'_>,
    df: &Py<PyAny>,
    source_library: &DataFrameLibrary,
) -> PyResult<ImportedDataFrame> {
    let bound = df.bind(py);

    let batches = match source_library {
        DataFrameLibrary::Pandas => return convert_pandas_to_batches(py, bound),
        DataFrameLibrary::Polars => convert_polars_to_batches(py, bound),
        DataFrameLibrary::PyArrow => import_batches_from_pyarrow(py, bound),
        DataFrameLibrary::Custom(_) => {
            // The same importer as every other arm. A producer that carries its
            // batches the way a pyarrow Table does is walked in full here too:
            // reducing it to a single array capsule would leave the
            // first-batch-only read alive on the one path that has no library
            // to name in the error below.
            if bound.hasattr("__arrow_c_array__")? {
                import_batches_from_pyarrow(py, bound)
            } else {
                Err(PyTypeError::new_err(format!(
                    "Unsupported DataFrame type: {}. Must implement Arrow PyCapsule protocol.",
                    source_library
                )))
            }
        }
    }?;
    Ok(ImportedDataFrame {
        batches,
        container_markers: HashMap::new(),
        scalar_markers: HashMap::new(),
        native_types: None,
    })
}

/// Convert a pandas DataFrame to its Arrow batches.
///
/// An Arrow-backed frame whose columns are chunked exports as several batches,
/// which is why this returns the whole sequence rather than `to_batches()[0]`.
fn convert_pandas_to_batches(py: Python<'_>, df: &Bound<'_, PyAny>) -> PyResult<ImportedDataFrame> {
    let pyarrow = py.import("pyarrow").map_err(|_| {
        PyRuntimeError::new_err(
            "pyarrow required for pandas DataFrames. Install with: pip install pyarrow",
        )
    })?;

    // Convert pandas to pyarrow Table, falling back to string arrays for mixed object columns (#976)
    let inputs_mod = py.import("dataprof._inputs")?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("container_markers", true)?;
    type Markers = HashMap<usize, Vec<bool>>;
    let (pa_table, container_markers, scalar_markers): (Py<PyAny>, Markers, Markers) = inputs_mod
        .getattr("_pandas_to_pyarrow_table")?
        .call((df, &pyarrow), Some(&kwargs))?
        .extract()?;

    // The pandas dtypes, read before the frame's Arrow form replaces them: an
    // `object` column's Arrow type is what pyarrow inferred from its values,
    // not a declaration (#906).
    let native_types: Vec<Option<String>> = inputs_mod
        .getattr("_pandas_native_types")?
        .call1((df, pa_table.bind(py)))?
        .extract()?;

    let batches = import_batches_from_pyarrow(py, pa_table.bind(py))?;
    let num_columns = batches[0].num_columns();
    let num_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    for (label, layout) in [
        ("container", &container_markers),
        ("scalar", &scalar_markers),
    ] {
        for (&column_index, markers) in layout {
            if column_index >= num_columns {
                return Err(PyValueError::new_err(format!(
                    "{label} marker column {column_index} is outside the Arrow table schema"
                )));
            }
            if markers.len() != num_rows {
                return Err(PyValueError::new_err(format!(
                    "{label} markers for column {column_index} must match the Arrow table's row count"
                )));
            }
        }
    }
    Ok(ImportedDataFrame {
        batches,
        container_markers,
        scalar_markers,
        native_types: Some(native_types),
    })
}

/// Convert a polars DataFrame to its Arrow batches.
///
/// `pl.concat(..., rechunk=False)` and `vstack` both leave a frame multi-chunk,
/// so the sequence here routinely has more than one entry.
fn convert_polars_to_batches(
    py: Python<'_>,
    df: &Bound<'_, PyAny>,
) -> PyResult<Vec<ImportedBatch>> {
    // polars DataFrame has to_arrow() method
    if df.hasattr("to_arrow")? {
        let arrow_data = df.call_method0("to_arrow")?;
        import_batches_from_pyarrow(py, &arrow_data)
    } else {
        // Name the object actually passed: a LazyFrame reaches this arm too,
        // and calling it a DataFrame sent users looking for an export bug.
        let type_name = df.get_type().name()?;
        let hint = if df.hasattr("collect")? && df.hasattr("collect_batches")? {
            "; call .collect() to pass a DataFrame, or .collect_batches() to stream flat selections (list, struct, or map columns require .collect())"
        } else if df.hasattr("collect")? {
            "; call .collect() and pass the resulting DataFrame"
        } else {
            ""
        };
        Err(PyTypeError::new_err(format!(
            "polars {type_name} has no Arrow export (to_arrow){hint}"
        )))
    }
}

/// Import a pyarrow Table, RecordBatch, or any Arrow PyCapsule producer as a
/// sequence of batches.
///
/// A Table keeps its chunking rather than being flattened here: the caller
/// analyzes batch by batch, so a large chunked Table never has to exist as one
/// contiguous RecordBatch.
fn import_batches_from_pyarrow(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<Vec<ImportedBatch>> {
    let type_name = obj.get_type().name()?.to_string();

    // Match the Table API rather than the type name alone. A PyCapsule producer
    // whose class happens to be called "Table" is not a pyarrow Table, and would
    // otherwise fail on the missing to_batches() instead of importing.
    if type_name == "Table" && obj.hasattr("to_batches")? {
        let batches = obj.call_method0("to_batches")?;
        let batch_list: Vec<Py<PyAny>> = batches.extract()?;

        if batch_list.is_empty() {
            // A zero-row source is analyzable, not unusable. It carries a
            // declared schema, and the file paths already profile that shape:
            // a header-only CSV reports 0 rows over its declared columns rather
            // than raising. Refusing it here made emptiness unrepresentable
            // through the Arrow entry points, so a caller profiling a filtered
            // frame had to special-case the filter matching nothing, which is
            // the case they were profiling to detect.
            //
            // pyarrow returns no batches at all for a zero-row Table, so the
            // columns have to come from the schema instead of from a batch.
            let schema = import_schema_from_pycapsule(obj)?.ok_or_else(|| {
                // Worded for the source, not for pyarrow: pandas and polars
                // frames reach this same guard after converting, and "Table is
                // empty" is not what those callers passed in.
                PyValueError::new_err(
                    "Arrow source is empty: it holds no record batches and exposes no schema, so its columns cannot be reported",
                )
            })?;
            return Ok(vec![ImportedBatch::new(RecordBatch::new_empty(Arc::new(
                schema,
            )))]);
        }

        // Every batch, not just the first. A chunked Table profiled as
        // batch_list[0] reports on a prefix of the data without saying it did
        // so, which is worse than refusing outright.
        let mut imported = Vec::with_capacity(batch_list.len());
        for batch in &batch_list {
            imported.push(import_via_pycapsule(py, batch.bind(py))?);
        }
        Ok(imported)
    } else if type_name == "RecordBatch" || obj.hasattr("__arrow_c_array__")? {
        // Any Arrow PyCapsule producer, which is what profile() documents
        // accepting. RecordBatch is named only so the error below can list it.
        Ok(vec![import_via_pycapsule(py, obj)?])
    } else {
        // A Dataset or Scanner is lazy and exports nothing until read, and an
        // IPC file reader (pyarrow.ipc.open_file) is neither a stream nor a
        // table; point at the call that turns each into a source profile()
        // accepts.
        let hint = if obj.hasattr("to_reader")? {
            "; pass .to_reader() to stream it, or .to_table()"
        } else if obj.hasattr("scanner")? {
            "; pass .scanner().to_reader() to stream it, or .to_table()"
        } else if obj.hasattr("get_batch")? && obj.hasattr("read_all")? {
            "; pass .read_all(), or stream the file with import pyarrow.dataset as ds; ds.dataset(path, format=\"ipc\").scanner().to_reader()"
        } else {
            ""
        };
        Err(PyTypeError::new_err(format!(
            "Expected a pyarrow Table, RecordBatch or RecordBatchReader, or an object implementing the Arrow PyCapsule interface (__arrow_c_array__ or __arrow_c_stream__), got {type_name}{hint}"
        )))
    }
}

/// Import the declared schema of an Arrow producer through the C Data Interface.
///
/// A zero-row source has no batch to carry its schema, so it is read from the
/// producer itself. Where that lives depends on the producer: pyarrow exposes
/// the capsule on `Table.schema` and not on the Table, while an object written
/// against the PyCapsule interface alone carries `__arrow_c_schema__` directly.
/// Both are tried, most specific first, so neither kind of source loses its
/// columns to an empty batch list.
///
/// `Ok(None)` means the producer exposes no schema at all, which is the one
/// case where a zero-row source genuinely cannot be profiled: nothing names its
/// columns. That is distinct from `Err`, which means a schema was offered and
/// could not be imported.
fn import_schema_from_pycapsule(obj: &Bound<'_, PyAny>) -> PyResult<Option<Schema>> {
    let holder = if obj.hasattr("__arrow_c_schema__")? {
        obj.clone()
    } else if obj.hasattr("schema")? {
        let schema = obj.getattr("schema")?;
        if !schema.hasattr("__arrow_c_schema__")? {
            return Ok(None);
        }
        schema
    } else {
        return Ok(None);
    };

    let capsule = holder.call_method0("__arrow_c_schema__")?;
    let schema_cap: &Bound<'_, PyCapsule> = capsule
        .cast()
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule for schema"))?;

    // Validates the capsule name against the Arrow C Data Interface spec, so a
    // capsule holding something other than the struct reinterpreted below is
    // rejected here rather than transmuted. Returns `NonNull`, hence no null
    // check.
    let ffi_schema_ptr = schema_cap
        .pointer_checked(Some(c"arrow_schema"))
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule named \"arrow_schema\""))?
        .as_ptr() as *mut FFI_ArrowSchema;

    // Safety invariants, matching `import_via_pycapsule`:
    //  1. The pointer comes from a PyCapsule validated above as an Arrow C Data
    //     Interface schema.
    //  2. `from_raw()` takes ownership by nullifying the release callback at the
    //     original pointer location, so the struct returned here is the sole
    //     owner and releases on drop, including on the error path below.
    //  3. `Schema::try_from` borrows the struct and copies out of it; it never
    //     takes ownership, so the drop above is the only release.
    let schema = unsafe {
        let ffi_schema = FFI_ArrowSchema::from_raw(ffi_schema_ptr);
        Schema::try_from(&ffi_schema)
            .map_err(|e| PyRuntimeError::new_err(format!("FFI schema import failed: {}", e)))?
    };

    Ok(Some(schema))
}

/// Import RecordBatch via PyCapsule protocol.
///
/// This function properly consumes the PyCapsules by using FFI_ArrowArray::from_raw()
/// which nullifies the release callback in the capsule, preventing double-free when
/// the capsule is later destroyed by Python.
fn import_via_pycapsule(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<ImportedBatch> {
    // Check for __arrow_c_array__ method
    if !obj.hasattr("__arrow_c_array__")? {
        return Err(PyTypeError::new_err(
            "Object does not implement Arrow PyCapsule interface (__arrow_c_array__)",
        ));
    }

    // Get capsules - pass None for requested_schema
    let result = obj.call_method1("__arrow_c_array__", (py.None(),))?;
    let tuple: (Bound<'_, PyAny>, Bound<'_, PyAny>) = result.extract()?;
    let (schema_capsule, array_capsule) = tuple;

    // Extract PyCapsule references using Bound::cast (non-deprecated)
    let schema_cap: &Bound<'_, PyCapsule> = schema_capsule
        .cast()
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule for schema"))?;
    let array_cap: &Bound<'_, PyCapsule> = array_capsule
        .cast()
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule for array"))?;

    // Resolve the capsule pointers before entering the unsafe block. Both
    // accessors validate the capsule name against the Arrow C Data Interface
    // spec, so a capsule holding something other than the struct we are about to
    // reinterpret is rejected here rather than transmuted below. They return
    // `NonNull`, which is why no null check follows.
    let ffi_schema_ptr = schema_cap
        .pointer_checked(Some(c"arrow_schema"))
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule named \"arrow_schema\""))?
        .as_ptr() as *mut FFI_ArrowSchema;
    let ffi_array_ptr = array_cap
        .pointer_checked(Some(c"arrow_array"))
        .map_err(|_| PyTypeError::new_err("Expected PyCapsule named \"arrow_array\""))?
        .as_ptr() as *mut FFI_ArrowArray;

    // Get raw pointers from capsules and properly consume them.
    //
    // Safety invariants:
    //  1. The pointers come from pyarrow PyCapsules and point to valid
    //     Arrow C Data Interface structs.
    //  2. `from_raw()` takes ownership by nullifying the release callback at
    //     the original pointer location. The returned struct now owns the
    //     callback and will invoke it on Drop.
    //  3. `from_ffi_and_data_type()` consumes `ffi_array` by value. On success,
    //     ownership moves into the returned ArrayData. On failure (Err), or on
    //     an early return before calling it, Rust drops `ffi_array`, invoking
    //     the release callback.
    //  4. `ffi_schema` is borrowed by reference and dropped at block exit.
    //  5. No allocating or panicking calls exist between the two `from_raw`
    //     calls, so both are always consumed together.
    let (declared_fields, array_data) = unsafe {
        // from_raw: takes ownership by nullifying release at the source pointer.
        // No panicking code between these two calls.
        let ffi_array = FFI_ArrowArray::from_raw(ffi_array_ptr);
        let ffi_schema = FFI_ArrowSchema::from_raw(ffi_schema_ptr);

        let declared_type = ArrowDataType::try_from(&ffi_schema)
            .map_err(|e| PyRuntimeError::new_err(format!("FFI import failed: {}", e)))?;
        // A record batch is a struct array. StructArray::from panics on anything
        // else, so reject it here: any object implementing __arrow_c_array__ can
        // reach this point, and a bare Int64Array must produce an error rather than
        // an "entered unreachable code" panic across the FFI boundary.
        let ArrowDataType::Struct(declared_fields) = declared_type else {
            return Err(PyTypeError::new_err(format!(
                "Arrow PyCapsule import expects a struct-typed array (a record batch), got {}",
                declared_type
            )));
        };
        // Relax `nullable = false` on the imported data type so arrow-rs does
        // not refuse a column declared `not null` that holds nulls (#1483).
        // `declared_fields` keeps the producer's original schema for reporting.
        let relaxed_type = dataprof_parquet::relax_data_type_nullability(&ArrowDataType::Struct(
            declared_fields.clone(),
        ));
        let array_data = arrow::ffi::from_ffi_and_data_type(ffi_array, relaxed_type)
            .map_err(|e| PyRuntimeError::new_err(format!("FFI import failed: {}", e)))?;
        (declared_fields, array_data)
    };

    // Split the struct into its children and its null mask, preserving the row
    // count of a struct with no fields (#723). The mask is applied once the row
    // limit and column selection are known (#1474).
    let struct_array = arrow::array::StructArray::from(array_data);
    let (batch, row_nulls) = dataprof_parquet::struct_array_into_parts(&struct_array)
        .map_err(|e| PyRuntimeError::new_err(format!("RecordBatch creation failed: {e}")))?;
    let declared_schema = Arc::new(Schema::new(declared_fields));
    Ok(ImportedBatch {
        batch,
        declared_schema,
        row_nulls,
    })
}

/// Validate an FFI-imported batch, then fold it into the analyzer.
///
/// `arrow::ffi::from_ffi` builds its `ArrayData` with `ArrayData::new_unchecked`
/// and only realigns buffers, so nothing on the import path checks buffer
/// lengths, offsets, UTF-8 or dictionary keys. Invalid data therefore reaches
/// the analyzers, where the first accessor to touch it panics: a
/// `dictionary<int8, utf8>` carrying key 99 against a two-element dictionary
/// aborts inside arrow's `ArrayFormatter::value()`. pyo3 derives
/// `PanicException` from `BaseException` precisely so it is *not* caught by
/// accident, so `except Exception` around `profile()` does not catch it.
///
/// `validate_full()` is the check arrow-rs already implements: recursive, and
/// covering the dictionary-key bounds the FFI import skips. It runs on every
/// analyzed batch rather than behind a flag, because it is cheap next to the
/// work it guards. On a 200k-row batch with two wide string columns it costs
/// about 0.6% of the profiling pass that follows (1.8ms against 317ms), which
/// is not a price worth a configuration knob.
///
/// Validating here, rather than at import, is what keeps `max_rows` bounded.
/// Import is zero-copy and O(1) per batch, but validation is O(n): running it
/// on import would scan every value of every batch of a chunked Table even
/// when a two-row profile was asked for. Sitting immediately before
/// `process_batch` means exactly the rows that get analyzed get validated, and
/// no analyzer can be fed unvalidated data. `check_bounds` and the offset
/// checks honour `ArrayData::offset`, so a batch sliced by the row limit
/// validates only its slice.
///
/// The corollary is deliberate: corruption in rows beyond `max_rows` is not
/// reported, because those rows are never read.
fn analyze_imported_batch(
    analyzer: &mut RecordBatchAnalyzer,
    batch: &ImportedBatch,
    container_markers: &[Option<&[bool]>],
    scalar_markers: &[Option<&[bool]>],
    initialize_schema: bool,
) -> PyResult<()> {
    for column in batch.batch.columns() {
        validate_imported_array(&column.to_data())?;
    }
    // Masked after validation: decoding a run-end encoded column to mask it
    // reads its run ends.
    let masked = batch.masked(analyzer)?;
    if initialize_schema {
        analyzer
            // Null rules were validated against the source schema by
            // `column_indices`; a rule may name a column the projection drops.
            .initialize_projected_schema(masked.schema().as_ref())
            .map_err(crate::errors::analyzer_error_to_py)?;
        for field in batch.declared_schema().fields() {
            analyzer.set_native_type(
                field.name(),
                Some(NativeType::new(
                    NativeType::ARROW,
                    dataprof_parquet::arrow_type_name(field),
                )),
            );
        }
    }
    analyzer
        .process_batch_with_markers(&masked, container_markers, scalar_markers)
        .map_err(crate::errors::analyzer_error_to_py)
}

/// One batch's rows of each column's markers.
fn slice_markers(
    markers: &[Option<Vec<bool>>],
    rows: std::ops::Range<usize>,
) -> Vec<Option<&[bool]>> {
    markers
        .iter()
        .map(|markers| markers.as_ref().map(|markers| &markers[rows.clone()]))
        .collect()
}

/// Markers by original column position, reordered to the analyzed columns:
/// one entry per column, or none when no column has markers.
fn ordered_markers(
    mut markers: HashMap<usize, Vec<bool>>,
    num_columns: usize,
    indices: &Option<Vec<usize>>,
) -> Vec<Option<Vec<bool>>> {
    if markers.is_empty() {
        return Vec::new();
    }
    match indices {
        Some(indices) => indices.iter().map(|index| markers.remove(index)).collect(),
        None => (0..num_columns)
            .map(|index| markers.remove(&index))
            .collect(),
    }
}

/// Reject data that does not satisfy the Arrow columnar spec.
///
/// The input is invalid, so this is a `ValueError`, the same class the CSV and
/// JSON paths raise for malformed data.
fn validate_imported_array(array_data: &arrow::array::ArrayData) -> PyResult<()> {
    array_data.validate_full().map_err(|e| {
        PyValueError::new_err(format!(
            "Arrow data received over the C Data Interface violates the Arrow \
             columnar spec and cannot be profiled: {e}"
        ))
    })
}
