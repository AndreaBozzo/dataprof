//! Explicit CSV encodings at the Rust API and raw mmap boundaries.

use std::io::Write;

use dataprof::{CsvEncoding, DataProfilerError, Profiler};
use tempfile::NamedTempFile;

fn csv_file(bytes: &[u8]) -> NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(bytes).unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn legacy_encoded_csv_matches_a_utf8_profile() {
    let legacy = csv_file(b"name;amount\r\n\"caf\xe9\r\ncr\xe8me\";12\r\n\"\x80\";7\r\n");
    let utf8 = csv_file("name;amount\r\n\"café\r\ncrème\";12\r\n\"€\";7\r\n".as_bytes());
    let profiler = Profiler::new().csv_delimiter(b';').csv_flexible(false);
    let reference = profiler.analyze_file(utf8.path()).unwrap();
    let report = profiler
        .csv_encoding(CsvEncoding::Windows1252)
        .analyze_file(legacy.path())
        .unwrap();

    assert_eq!(report.execution.rows_processed, 2);
    let actual = serde_json::to_value(report).unwrap();
    let expected = serde_json::to_value(reference).unwrap();
    assert_eq!(actual["column_profiles"], expected["column_profiles"]);
    assert_eq!(actual["quality"], expected["quality"]);
}

#[test]
fn strict_legacy_csv_reports_the_raw_byte() {
    let first_chunk = b"name,price\nfirst,1\n";
    for (encoding, valid_row) in [
        (CsvEncoding::Latin1, &b"caf\xe9,10\n"[..]),
        (CsvEncoding::Windows1252, &b"caf\xe9\x80,10\n"[..]),
    ] {
        let raw_byte = first_chunk.len() + valid_row.len();
        let bytes = [first_chunk.as_slice(), valid_row, b"broken\n"].concat();
        let file = csv_file(&bytes);
        let error = Profiler::new()
            .csv_flexible(false)
            .csv_encoding(encoding)
            .analyze_file(file.path())
            .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains(&format!("record 3 (line 4, byte: {raw_byte})")),
            "{encoding:?}: {message}"
        );
    }
}

#[test]
fn legacy_encodings_reject_non_ascii_syntax() {
    let file = csv_file(b"name,price\ncaf\xe9,10\n");
    let error = Profiler::new()
        .csv_encoding(CsvEncoding::Latin1)
        .csv_delimiter(0xe9)
        .analyze_file(file.path())
        .unwrap_err();
    assert!(matches!(
        error,
        DataProfilerError::InvalidConfiguration { .. }
    ));
    assert!(error.to_string().contains("ASCII"));
}
