use dataprof::{DataProfilerError, DataSource, FileFormat, Profiler};

use std::path::Path;

fn file_source(path: &Path) -> DataSource {
    DataSource::File {
        path: path.display().to_string(),
        format: Profiler::detect_format(path),
        size_bytes: 0,
        modified_at: None,
        parquet_metadata: None,
        csv_metadata: None,
    }
}

fn check_error(
    wrong: &mut Vec<String>,
    route: &str,
    path: &Path,
    result: Result<(), DataProfilerError>,
) {
    let expected = format!(
        "I/O error: {} is a directory\n\
         A directory cannot be profiled as one source yet. Profile one part file or run \
         `python -m dataprof.check DIR` to check each supported file separately.",
        path.display()
    );
    match result {
        Err(err @ DataProfilerError::IoError { .. }) if err.to_string() == expected => {}
        Err(err) => wrong.push(format!("{route} ({}): {err}", path.display())),
        Ok(()) => wrong.push(format!(
            "{route} ({}): succeeded unexpectedly",
            path.display()
        )),
    }
}

#[test]
fn sync_file_routes_report_directory() {
    let directory = tempfile::tempdir().unwrap();
    let mut wrong = Vec::new();
    for name in ["parts", "parts.csv", "parts.parquet"] {
        let path = directory.path().join(name);
        std::fs::create_dir(&path).unwrap();
        let profiler = Profiler::new();
        let explicit = Profiler::new().format(FileFormat::Csv);
        let source = file_source(&path);
        for (route, result) in [
            (
                "Profiler::analyze_file",
                profiler.analyze_file(&path).map(|_| ()),
            ),
            (
                "Profiler::analyze_source",
                profiler.analyze_source(&source).map(|_| ()),
            ),
            (
                "quick_quality_check",
                dataprof::quick_quality_check(&path).map(|_| ()),
            ),
            (
                "quick_quality_check_source",
                dataprof::quick_quality_check_source(&source).map(|_| ()),
            ),
            ("infer_schema", dataprof::infer_schema(&path).map(|_| ())),
            (
                "quick_row_count",
                dataprof::quick_row_count(&path).map(|_| ()),
            ),
            (
                "analyze_structure",
                dataprof::analyze_structure(&path, None).map(|_| ()),
            ),
            (
                "Profiler::infer_schema",
                profiler.infer_schema(&path).map(|_| ()),
            ),
            (
                "Profiler::quick_row_count",
                profiler.quick_row_count(&path).map(|_| ()),
            ),
            (
                "Profiler::analyze_structure",
                profiler.analyze_structure(&path, None).map(|_| ()),
            ),
            (
                "Profiler::infer_schema with format",
                explicit.infer_schema(&path).map(|_| ()),
            ),
            (
                "Profiler::quick_row_count with format",
                explicit.quick_row_count(&path).map(|_| ()),
            ),
            (
                "Profiler::analyze_structure with format",
                explicit.analyze_structure(&path, None).map(|_| ()),
            ),
        ] {
            check_error(&mut wrong, route, &path, result);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[cfg(feature = "async-streaming")]
#[tokio::test]
async fn async_file_routes_report_directory() {
    let directory = tempfile::tempdir().unwrap();
    let mut wrong = Vec::new();
    for name in ["parts", "parts.csv", "parts.parquet"] {
        let path = directory.path().join(name);
        std::fs::create_dir(&path).unwrap();
        let profiler = Profiler::new();
        let source = file_source(&path);
        for (route, result) in [
            (
                "Profiler::profile_file",
                profiler.profile_file(&path).await.map(|_| ()),
            ),
            (
                "Profiler::analyze_source_async",
                profiler.analyze_source_async(&source).await.map(|_| ()),
            ),
        ] {
            check_error(&mut wrong, route, &path, result);
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
