//! Boundary values for the scan driver (#886).
use dataprof::{CsvParserConfig, DataSource, JsonParserConfig, ProfileReport, TruncationReason};
use std::io::Write;

fn input(suffix: &str, data: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(data.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn assert_prefix(report: ProfileReport, cap: usize, total: usize) {
    let DataSource::File {
        size_bytes: size, ..
    } = report.data_source
    else {
        panic!("a file source");
    };
    let e = report.execution;
    assert_eq!(e.rows_processed, cap.min(total));
    assert_eq!(e.source_exhausted, cap >= total);
    assert_eq!(
        e.truncation_reason,
        (cap < total).then_some(TruncationReason::MaxRows(cap as u64))
    );
    if e.source_exhausted {
        assert_eq!(e.bytes_consumed, Some(size));
    } else {
        // One record past the cap may have been read to find it.
        assert!(e.bytes_consumed.is_none_or(|count| count <= size));
    }
    assert_eq!(e.memory_peak_mb, None);
}

#[test]
fn row_caps_count_records_and_require_an_unread_record() {
    let csv = input(".csv", "n\n1\n2\n");
    let lines = input(".jsonl", "{\"n\":1}\n\n{\"n\":2}\n \n");
    let array = input(".json", "[{\"n\":1},{\"n\":2}]");
    let object = input(".json", "{\"n\":1}");
    for cap in [0, 1, 2, 3, usize::MAX] {
        assert_prefix(
            dataprof::analyze_csv_file(csv.path(), &CsvParserConfig::default().max_rows(Some(cap)))
                .unwrap(),
            cap,
            2,
        );
        for (file, total) in [(&lines, 2), (&array, 2), (&object, 1)] {
            assert_prefix(
                dataprof::analyze_json_file(
                    file.path(),
                    &JsonParserConfig::default().with_max_rows(cap),
                )
                .unwrap(),
                cap,
                total,
            );
        }
    }
}

#[cfg(feature = "arrow")]
mod columnar {
    use super::*;
    use dataprof::{ProgressEvent, ProgressSink, StopCondition};
    use dataprof_parquet::ArrowProfiler;
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    #[test]
    fn decoder_bounds_and_byte_stop_use_the_unread_record() {
        let csv = input(".csv", "n,v\n1,a\n2,b\n3\n4,d\n");
        let run = |stop| {
            ArrowProfiler::new()
                .batch_size(2)
                .csv_config(CsvParserConfig::default())
                .stop_condition(stop)
                .analyze_csv_file(csv.path())
                .unwrap()
                .execution
        };
        for cap in [0, 3, 4, 5, usize::MAX] {
            let e = run(StopCondition::MaxRows(cap as u64));
            assert_eq!(e.rows_processed, cap.min(4));
            assert_eq!(
                e.truncation_reason,
                (cap < 4).then_some(TruncationReason::MaxRows(cap as u64))
            );
            assert_eq!(e.source_exhausted, cap >= 4);
        }
        let both = |cap| {
            run(StopCondition::Any(vec![
                StopCondition::MaxBytes(1),
                StopCondition::MaxRows(cap),
            ]))
        };
        let bytes = both(3);
        assert_eq!(bytes.rows_processed, 2);
        assert_eq!(bytes.ragged_row_count, Some(0));
        assert_eq!(bytes.truncation_reason, Some(TruncationReason::MaxBytes(1)));
        let rows = both(2);
        assert_eq!(rows.rows_processed, 2);
        assert_eq!(rows.truncation_reason, Some(TruncationReason::MaxRows(2)));
        let last = input(".csv", "n,v\n1,a\n2,b\n\n");
        let full = ArrowProfiler::new()
            .batch_size(2)
            .stop_condition(StopCondition::MaxBytes(1))
            .analyze_csv_file(last.path())
            .unwrap()
            .execution;
        assert!(full.source_exhausted);
        assert_eq!(full.truncation_reason, None);
        assert_eq!(
            full.bytes_consumed,
            Some(last.as_file().metadata().unwrap().len())
        );
        assert_eq!(full.rows_processed, 2);
    }

    #[test]
    fn wide_retry_restarts_totals_but_keeps_progress_history() {
        let csv = input(".csv", "n,v\n1,a\n2,b\n3,c,extra\n4,d\n5,e\n");
        let size = csv.as_file().metadata().unwrap().len();
        let events = Arc::new(Mutex::new(Vec::new()));
        let received = events.clone();
        let report = ArrowProfiler::new()
            .batch_size(2)
            .csv_config(CsvParserConfig::default())
            .stop_condition(StopCondition::MaxBytes(size + 1))
            .progress(
                ProgressSink::Callback(Arc::new(move |event| received.lock().unwrap().push(event))),
                Duration::ZERO,
            )
            .analyze_csv_file(csv.path())
            .unwrap();
        assert_eq!(report.execution.rows_processed, 5);
        assert_eq!(report.execution.bytes_consumed, Some(size));
        assert_eq!(report.execution.ragged_row_count, Some(1));
        assert_eq!(report.column_profiles[0].total_count, 5);
        let events = events.lock().unwrap();
        let mut history = Vec::new();
        for event in events.iter() {
            history.push(match event {
                ProgressEvent::Started {
                    estimated_total_rows: None,
                    estimated_total_bytes: Some(bytes),
                } => ("start", 0, *bytes),
                ProgressEvent::SchemaDetected { column_names } if column_names == &["n", "v"] => {
                    ("schema", 0, 0)
                }
                ProgressEvent::ChunkProcessed {
                    rows_processed,
                    bytes_consumed,
                    ..
                } => ("chunk", *rows_processed, *bytes_consumed),
                ProgressEvent::Finished {
                    total_rows,
                    total_bytes,
                    truncated: false,
                    ..
                } => ("finish", *total_rows, *total_bytes),
                other => panic!("unexpected progress event {other:?}"),
            });
        }
        assert_eq!(
            history,
            [
                ("start", 0, size),
                ("schema", 0, 0),
                ("chunk", 2, size),
                ("chunk", 2, size),
                ("chunk", 4, size),
                ("chunk", 5, size),
                ("finish", 5, size)
            ]
        );
    }
}
