//! An Arrow C stream records `format: arrow`, and the baseline gate reads it as
//! declaring its columns, as it reads a CSV or Parquet source (#1230). A
//! stored stream report without a format keeps the conservative reading.
//!
//! The Arrow C stream route lives in the Python binding, so
//! `python/tests/test_arrow_stream_format.py` covers the reports it writes.
//! This file covers the gate's reading of a stored report, and every file,
//! reader and URL route refusing an `arrow` format override.

use std::io::Write;

use dataprof::{
    CheckCode, DataSource, FileFormat, ProfileReport, Profiler, QualityPolicy, StopCondition,
};
use dataprof_core::StreamSourceSystem;

const NO_NOTE_CSV: &str = "id,amount\n1,10\n2,20\n3,30\n";

fn file(suffix: &str, contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(suffix).tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

/// The outcome of `require_columns(["note"])`: `passed`, `failed` or the
/// reason it was not evaluated.
fn note_outcome(report: &ProfileReport) -> String {
    let result = QualityPolicy::new()
        .require_columns(["note"])
        .evaluate(report)
        .unwrap();
    let check = result
        .checks
        .iter()
        .find(|check| check.code == CheckCode::RequireColumn)
        .unwrap();
    let document = serde_json::to_value(check).unwrap();
    let text = |key: &str| document[key].as_str().unwrap_or_default().to_string();
    match text("status").as_str() {
        "not_evaluated" => format!("{}:{}", text("reason"), text("gap")),
        status => status.to_string(),
    }
}

/// A report capped at one row, re-labelled as the stream source the Arrow C
/// stream route writes, with `format`.
fn capped_stream_report(format: Option<FileFormat>) -> ProfileReport {
    let csv = file(".csv", NO_NOTE_CSV);
    let mut report = Profiler::new()
        .stop_when(StopCondition::MaxRows(1))
        .analyze_file(csv.path())
        .unwrap();
    report.data_source = DataSource::Stream {
        topic: "arrow_stream".to_string(),
        batch_id: "all".to_string(),
        partition: None,
        consumer_group: None,
        source_system: Some(StreamSourceSystem::Custom("arrow_c_stream".to_string())),
        format,
        session_id: None,
        first_record_at: None,
        last_record_at: None,
        csv_metadata: None,
    };
    report
}

#[test]
fn a_capped_arrow_stream_declares_its_columns() {
    let mut wrong = Vec::new();
    for (format, expected) in [
        (Some(FileFormat::Arrow), "failed"),
        (None, "evidence_incomplete:truncated"),
        (Some(FileFormat::Jsonl), "evidence_incomplete:truncated"),
    ] {
        let report = capped_stream_report(format.clone());
        let outcome = note_outcome(&report);
        if outcome != expected {
            wrong.push((format!("{format:?} in memory"), outcome));
        }
        let text = serde_json::to_string(&report).unwrap();
        let stored: ProfileReport = serde_json::from_str(&text).unwrap();
        let outcome = note_outcome(&stored);
        if outcome != expected {
            wrong.push((format!("{format:?} stored"), outcome));
        }
    }
    assert!(wrong.is_empty(), "wrong outcomes: {wrong:#?}");
}

/// Only the Arrow C stream route records `arrow`; a file or bytes source that
/// claims it declares nothing the gate can rely on.
#[test]
fn a_file_source_claiming_arrow_stays_conservative() {
    let mut report = capped_stream_report(None);
    report.data_source = DataSource::File {
        path: "data.arrow".to_string(),
        format: FileFormat::Arrow,
        size_bytes: 0,
        modified_at: None,
        parquet_metadata: None,
        csv_metadata: None,
    };
    assert_eq!(note_outcome(&report), "evidence_incomplete:truncated");
}

#[test]
fn the_arrow_format_is_stored_as_arrow() {
    assert_eq!(
        serde_json::to_value(FileFormat::Arrow).unwrap(),
        serde_json::json!("arrow")
    );
    let read: FileFormat = serde_json::from_str("\"arrow\"").unwrap();
    assert_eq!(read, FileFormat::Arrow);
    assert_eq!(FileFormat::Arrow.to_string(), "arrow");
    // No file is detected as an Arrow stream, whatever its extension.
    assert_eq!(
        Profiler::detect_format(std::path::Path::new("data.arrow")),
        FileFormat::Unknown("arrow".to_string())
    );
}

#[test]
fn no_file_route_reads_an_arrow_override() {
    let csv = file(".csv", NO_NOTE_CSV);
    let mut wrong = Vec::new();
    // The file route has no reader for `arrow` or an unknown format, so a
    // `.format()` naming one is refused, as the bytes route refuses it,
    // instead of reading the file as CSV (#891).
    for (format, named) in [
        (FileFormat::Arrow, "arrow"),
        (FileFormat::Unknown("xlsx".to_string()), "xlsx"),
    ] {
        let routes = [
            (
                format!("analyze_file with {format:?}"),
                Profiler::new()
                    .format(format.clone())
                    .analyze_file(csv.path()),
            ),
            (
                format!("analyze_bytes with {format:?}"),
                Profiler::new().analyze_bytes(NO_NOTE_CSV.as_bytes(), format, "data"),
            ),
        ];
        for (label, result) in routes {
            match result {
                Ok(report) => wrong.push(format!(
                    "{label} recorded {:?}",
                    serde_json::to_value(&report.data_source).unwrap()["format"]
                )),
                Err(error) => {
                    let rendered = error.to_string();
                    if error.category() != "unsupported_format" || !rendered.contains(named) {
                        wrong.push(format!("{label}: {}: {rendered}", error.category()));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "routes that did not refuse arrow: {wrong:#?}"
    );
}
