//! Boundary values for the scan driver (#886).
use dataprof::{CsvParserConfig, JsonParserConfig, ProfileReport, TruncationReason};
use std::io::Write;

fn input(suffix: &str, data: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(data.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

fn assert_prefix(report: ProfileReport, cap: usize, total: usize) {
    let e = report.execution;
    assert_eq!(e.rows_processed, cap.min(total));
    assert_eq!(e.source_exhausted, cap >= total);
    assert_eq!(
        e.truncation_reason,
        (cap < total).then_some(TruncationReason::MaxRows(cap as u64))
    );
    assert_eq!(e.bytes_consumed, None);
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
