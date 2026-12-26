use arrow::{array::Int32Array, record_batch::RecordBatch};
use dataprof::{Profiler, ProgressEvent};
use parquet::arrow::ArrowWriter;
use std::{
    fs::File,
    sync::{Arc, Mutex},
};

#[test]
fn one_scan_for_directory_and_explicit_parts() {
    let dir = tempfile::tempdir().unwrap();
    let paths = ["part2.parquet", "part10.parquet"].map(|name| dir.path().join(name));
    for (index, path) in paths.iter().enumerate() {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from(vec![index as i32, 2, 3])) as arrow::array::ArrayRef,
        )])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let report = Profiler::new().analyze_file(dir.path()).unwrap();
    let explicit = Profiler::new().analyze_parquet_parts(&paths).unwrap();
    let size: u64 = paths.iter().map(|p| p.metadata().unwrap().len()).sum();
    let finished = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&finished);
    let profiler = Profiler::new().on_progress(move |event| {
        if let ProgressEvent::Finished { total_bytes, .. } = event {
            sink.lock().unwrap().push(total_bytes);
        }
    });
    profiler.analyze_file(dir.path()).unwrap();
    profiler.analyze_parquet_parts(&paths).unwrap();
    assert_eq!(*finished.lock().unwrap(), [size, size]);
    assert_eq!(report.execution.rows_processed, 6);
    assert_eq!(report.source_identity, explicit.source_identity);
    assert_eq!(report.source_identity.unwrap().part_count, Some(2));
    assert_eq!(
        serde_json::to_value(report.column_profiles).unwrap(),
        serde_json::to_value(explicit.column_profiles).unwrap()
    );
}
