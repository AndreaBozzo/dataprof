use std::error::Error;

use arrow::array::StructArray;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use dataprof::{DataProfilerError, analyze_parquet_with_quality};
use dataprof_parquet::{RecordBatchAnalyzer, record_batch_analyzer::ColumnAnalyzer};
use parquet::errors::ParquetError;

#[test]
fn malformed_parquet_retains_reader_error() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"not a parquet file").unwrap();
    let error = analyze_parquet_with_quality(file.path()).unwrap_err();
    assert!(matches!(error, DataProfilerError::ParquetError { .. }));
    assert!(error.source().unwrap().is::<ParquetError>());
}

#[test]
fn duplicate_schema_keeps_its_category() {
    let field = Field::new("x", DataType::Int32, false);
    let schema = Schema::new(vec![field.clone(), field]);
    let initialize = || -> Result<(), DataProfilerError> {
        RecordBatchAnalyzer::new().initialize_projected_schema(&schema)?;
        Ok(())
    };
    assert!(matches!(
        initialize(),
        Err(DataProfilerError::DuplicateColumnName { .. })
    ));
}

#[test]
fn failed_array_cast_retains_arrow_error() {
    let process = || -> Result<(), DataProfilerError> {
        let mut analyzer = ColumnAnalyzer::new(&DataType::Int32);
        analyzer.process_array(&StructArray::new_empty_fields(1, None))?;
        Ok(())
    };
    let error = process().unwrap_err();
    assert!(matches!(error, DataProfilerError::ArrowError { .. }));
    assert!(error.source().unwrap().is::<ArrowError>());
}
