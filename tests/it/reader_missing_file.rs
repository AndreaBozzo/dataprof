//! Every reader names the missing path in a `FileNotFound` error, through the
//! one shared I/O mapping (`DataProfilerError::io_at`).

use std::path::Path;

use dataprof_core::{AnalysisOptions, DataProfilerError};

fn assert_names_missing_path(result: Result<impl Sized, DataProfilerError>, path: &Path) {
    match result {
        Err(DataProfilerError::FileNotFound { path: reported }) => {
            assert_eq!(reported, path.display().to_string());
        }
        Err(other) => panic!("expected FileNotFound, got {other:?}"),
        Ok(_) => panic!("a missing file produced a report"),
    }
}

#[test]
fn csv_reader_names_the_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent.csv");
    let result = dataprof_csv::analyze_csv_file_with_options(
        &path,
        &dataprof_csv::CsvParserConfig::default(),
        &AnalysisOptions::default(),
    );
    assert_names_missing_path(result, &path);
}

#[test]
fn json_reader_names_the_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent.jsonl");
    let result = dataprof_json::analyze_json_file_with_options(
        &path,
        &dataprof_json::JsonParserConfig::default(),
        &AnalysisOptions::default(),
    );
    assert_names_missing_path(result, &path);
}

#[cfg(feature = "parquet")]
#[test]
fn parquet_reader_names_the_missing_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("absent.parquet");
    let result = dataprof_parquet::analyze_parquet_with_options(
        &path,
        &dataprof_parquet::ParquetConfig::default(),
        &AnalysisOptions::default(),
    );
    assert_names_missing_path(result, &path);
}
