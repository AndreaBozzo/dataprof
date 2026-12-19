//! The Arrow entry: record batches, from memory or from a one-pass producer.
//!
//! [`Profiler::analyze_batch_source`] is the one implementation. The public
//! [`Profiler::analyze_batches`] and the Python table, DataFrame and stream
//! routes differ only in the [`BatchSource`] they hand it.

use std::collections::HashMap;
use std::time::Instant;

use arrow::array::RecordBatch;
use arrow::buffer::NullBuffer;
use arrow::datatypes::SchemaRef;
use dataprof_core::{DataProfilerError, DataSource, FileFormat, NativeType};
use dataprof_parquet::{RecordBatchAnalyzer, relax_data_type_nullability};
use dataprof_runtime::{ProfileReport, scan::Scan};

use super::{Profiler, stream_source};

/// One batch, and the null mask of the struct array it came from when that
/// struct has null rows. The mask is applied after the row cap and the column
/// selection, so a column the selection drops is never masked (#1474).
#[doc(hidden)]
pub struct SourceBatch {
    pub batch: RecordBatch,
    pub row_nulls: Option<NullBuffer>,
}

impl From<RecordBatch> for SourceBatch {
    fn from(batch: RecordBatch) -> Self {
        Self {
            batch,
            row_nulls: None,
        }
    }
}

/// The step an Arrow failure happened in, for a caller that words it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchStage {
    Project,
    Mask,
    Analyze,
}

/// Where batches come from, with the checks and error wording of its caller.
#[doc(hidden)]
pub trait BatchSource {
    type Error: From<DataProfilerError>;

    /// The next batch. `remaining` is what the row cap leaves: a source that
    /// validates its rows needs no more than that many.
    fn pull(&mut self, remaining: Option<usize>) -> Result<Option<SourceBatch>, Self::Error>;

    /// Refuse a selected column, by source position, before the first pull.
    fn check_columns(&self, _selected: &[usize]) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Validate exactly the rows and columns about to be read.
    fn check_batch(&self, _batch: &RecordBatch) -> Result<(), Self::Error> {
        Ok(())
    }

    fn stage_error(&self, _stage: BatchStage, error: DataProfilerError) -> Self::Error {
        error.into()
    }
}

/// What is known about a batch source before its first batch.
#[doc(hidden)]
pub struct BatchInput {
    pub schema: SchemaRef,
    /// The batches are already in memory, so another batch at the cap may be
    /// looked at: a cap equal to the row count then reads as a complete scan.
    pub materialized: bool,
    /// Declared types in schema order, when `schema` does not carry them.
    pub native_types: Option<Vec<Option<NativeType>>>,
    /// Per source column position, one flag per source row: cells that were
    /// containers before they became text.
    pub container_markers: HashMap<usize, Vec<bool>>,
    /// The same layout for cells that were typed scalars.
    pub scalar_markers: HashMap<usize, Vec<bool>>,
    /// The same layout for cells that were finite typed numbers.
    pub number_markers: HashMap<usize, Vec<bool>>,
    pub started: Instant,
}

impl BatchInput {
    pub fn new(schema: SchemaRef) -> Self {
        Self {
            schema,
            materialized: false,
            native_types: None,
            container_markers: HashMap::new(),
            scalar_markers: HashMap::new(),
            number_markers: HashMap::new(),
            started: Instant::now(),
        }
    }
}

struct Batches<I>(I);

impl<I, E> BatchSource for Batches<I>
where
    I: Iterator<Item = Result<RecordBatch, E>>,
    E: Into<DataProfilerError>,
{
    type Error = DataProfilerError;

    fn pull(&mut self, _: Option<usize>) -> Result<Option<SourceBatch>, DataProfilerError> {
        match self.0.next().transpose() {
            Ok(batch) => Ok(batch.map(SourceBatch::from)),
            Err(error) => Err(error.into()),
        }
    }
}

impl Profiler {
    /// Profile Arrow record batches in one forward pass.
    ///
    /// `schema` declares the columns, so a source with no batch still reports
    /// them. Every batch must match it. `batches` may fail, so a
    /// [`RecordBatchReader`](arrow::array::RecordBatchReader) fits directly,
    /// and batches in memory go in as `Ok` items. Memory holds one batch and
    /// the profiling state. The report records a stream named `name`.
    ///
    /// A failed batch is a profiling error: this function returns it and no
    /// report, so no [`QualityPolicy`](crate::QualityPolicy) verdict exists for
    /// the rows before it. A row cap gives a partial report instead, and a
    /// check that needs the whole source is then inconclusive. At the cap no
    /// further batch is pulled, so a cap equal to the row count also reports a
    /// truncated scan.
    ///
    /// Options that apply to files only are refused: `memory_limit_mb`, the CSV
    /// options, `content_digest(true)` and a byte limit in the stop condition.
    ///
    /// Arrays are read as Arrow guarantees them. Validate batches that came
    /// from an untrusted C Data Interface producer before passing them.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use dataprof::arrow::array::{Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader};
    /// use dataprof::arrow::datatypes::{DataType, Field, Schema};
    /// use dataprof::Profiler;
    ///
    /// let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    /// let batch = RecordBatch::try_new(
    ///     schema.clone(),
    ///     vec![Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]))],
    /// )?;
    /// let reader = RecordBatchIterator::new([Ok(batch)], schema);
    ///
    /// let report = Profiler::new().analyze_batches(reader.schema(), reader, "orders")?;
    /// assert_eq!(report.execution.rows_processed, 3);
    /// assert_eq!(report.column_profiles[0].null_count, 1);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn analyze_batches<E: Into<DataProfilerError>>(
        &self,
        schema: SchemaRef,
        batches: impl IntoIterator<Item = Result<RecordBatch, E>>,
        name: &str,
    ) -> Result<ProfileReport, DataProfilerError> {
        let config = &self.config;
        for (given, option) in [
            (config.memory_limit_mb.is_some(), "memory_limit_mb"),
            (config.csv_encoding.is_some(), "csv_encoding"),
            (config.csv_delimiter.is_some(), "csv_delimiter"),
            (config.csv_flexible.is_some(), "csv_flexible"),
            (config.content_digest == Some(true), "content_digest"),
        ] {
            if given {
                return Err(DataProfilerError::invalid_config(
                    &format!("analyze_batches cannot apply {option}"),
                    "Remove the option: it applies to files and bytes.",
                ));
            }
        }
        self.analyze_batch_source(
            BatchInput::new(schema),
            Batches(batches.into_iter()),
            |_, _| stream_source(name, FileFormat::Arrow),
        )
    }

    /// The option checks that need no schema, for a caller whose source can be
    /// taken only once: a refusal then leaves the source usable.
    #[doc(hidden)]
    pub fn check_batch_options(&self) -> Result<(), DataProfilerError> {
        self.validate_source_version()?;
        self.ensure_row_limit_only("Arrow input")?;
        let options = self.analysis_options();
        options
            .semantic_hints()
            .validate_quality_usage(options.include_quality())
    }

    /// The batch loop every Arrow route runs. `data_source` receives the rows
    /// and columns profiled.
    #[doc(hidden)]
    pub fn analyze_batch_source<S: BatchSource>(
        &self,
        input: BatchInput,
        mut source: S,
        data_source: impl FnOnce(usize, usize) -> DataSource,
    ) -> Result<ProfileReport, S::Error> {
        self.check_batch_options()?;
        self.profile_input(false, None, |options| {
            let BatchInput {
                schema,
                materialized,
                native_types,
                container_markers,
                scalar_markers,
                number_markers,
                started,
            } = input;
            let include_quality = options.include_quality();
            let hints = options.semantic_hints();
            let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
            let indices = options.column_indices(&names)?;
            let selected = match &indices {
                Some(indices) => indices.clone(),
                None => (0..names.len()).collect(),
            };
            source.check_columns(&selected)?;
            let profiled = schema
                .project(&selected)
                .map_err(|e| source.stage_error(BatchStage::Project, e.into()))?;
            hints.validate_names(
                &selected
                    .iter()
                    .map(|&i| names[i].as_str())
                    .collect::<Vec<_>>(),
            )?;
            let containers = ordered_markers(container_markers, &selected);
            let scalars = ordered_markers(scalar_markers, &selected);
            let numbers = ordered_markers(number_markers, &selected);

            let mut analyzer = RecordBatchAnalyzer::new()
                .with_analysis_options(options)
                .with_scan(Scan::new(self.stop_max_rows()));
            analyzer
                // Null rules were validated against the source schema by
                // `column_indices`; a rule may name a column the projection drops.
                .initialize_projected_schema(&profiled)
                .map_err(|e| source.stage_error(BatchStage::Analyze, e))?;
            if let Some(mut native_types) = native_types {
                for &index in &selected {
                    analyzer.set_native_type(&names[index], native_types[index].take());
                }
            }

            while materialized || !analyzer.scan().stop_before_record() {
                let remaining = analyzer.scan().remaining();
                let Some(SourceBatch {
                    mut batch,
                    mut row_nulls,
                }) = source.pull(remaining)?
                else {
                    break;
                };
                let start = analyzer.total_rows();
                let rows = analyzer.scan().batch_prefix(start, batch.num_rows());
                let truncated = analyzer.scan().truncated();
                if truncated && rows == 0 {
                    break;
                }
                if rows < batch.num_rows() {
                    batch = batch.slice(0, rows);
                    row_nulls = row_nulls.map(|nulls| nulls.slice(0, rows));
                }
                check_batch_schema(&schema, &batch, &selected)?;
                if indices.is_some() {
                    batch = batch
                        .project(&selected)
                        .map_err(|e| source.stage_error(BatchStage::Project, e.into()))?;
                }
                source.check_batch(&batch)?;
                if let Some(row_nulls) = &row_nulls {
                    batch = analyzer
                        .mask_struct_parent_nulls(&batch, row_nulls)
                        .map_err(|e| source.stage_error(BatchStage::Mask, e))?;
                }
                analyzer
                    .process_batch_with_markers(
                        &batch,
                        &slice_markers(&containers, start..start + rows),
                        &slice_markers(&scalars, start..start + rows),
                        &slice_markers(&numbers, start..start + rows),
                    )
                    .map_err(|e| source.stage_error(BatchStage::Analyze, e))?;
                if truncated {
                    break;
                }
            }

            let (scan, finished) = analyzer.finish(include_quality)?;
            let columns = finished.column_count();
            let execution = scan
                .execution(columns, started.elapsed().as_millis())
                .with_engine("columnar");
            Ok(finished.report(data_source(scan.rows(), columns), execution, options, None))
        })
    }
}

/// Refuse a batch that does not carry the declared columns. The analyzer would
/// cast a different type, and a failed cast reads as a null. Nested
/// nullability may differ: a producer can relax it to hold nulls (#1483).
fn check_batch_schema(
    declared: &SchemaRef,
    batch: &RecordBatch,
    selected: &[usize],
) -> Result<(), DataProfilerError> {
    let actual = batch.schema();
    if actual.fields().len() != declared.fields().len() {
        return Err(DataProfilerError::arrow_error(&format!(
            "a batch has {} columns, the schema declares {}",
            actual.fields().len(),
            declared.fields().len()
        )));
    }
    for &index in selected {
        let (want, got) = (declared.field(index), actual.field(index));
        let same_type = want.data_type() == got.data_type()
            || relax_data_type_nullability(want.data_type())
                .equals_datatype(&relax_data_type_nullability(got.data_type()));
        if want.name() != got.name() || !same_type {
            return Err(DataProfilerError::arrow_error(&format!(
                "batch column {index} is {:?} ({}), the schema declares {:?} ({})",
                got.name(),
                got.data_type(),
                want.name(),
                want.data_type()
            )));
        }
    }
    Ok(())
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

/// Markers by source column position, reordered to the profiled columns: one
/// entry per column, or none when no column has markers.
fn ordered_markers(
    mut markers: HashMap<usize, Vec<bool>>,
    selected: &[usize],
) -> Vec<Option<Vec<bool>>> {
    if markers.is_empty() {
        return Vec::new();
    }
    selected.iter().map(|index| markers.remove(index)).collect()
}
