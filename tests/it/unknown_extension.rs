//! A file whose extension no reader claims is refused with an error that names
//! the extension and the override, instead of being read as CSV (#511).

use dataprof::{FileFormat, Profiler};
use dataprof_core::DataProfilerError;

const CSV_TEXT: &[u8] = b"id,name\n1,a\n2,b\n";

#[test]
fn a_text_file_under_an_unknown_extension_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["export.dat", "sheet.xlsx", "events.LOG"] {
        let path = dir.path().join(name);
        std::fs::write(&path, CSV_TEXT).unwrap();
        let err = Profiler::new().analyze_file(&path).unwrap_err();
        let extension = name.rsplit('.').next().unwrap().to_ascii_lowercase();
        assert!(
            matches!(&err, DataProfilerError::UnsupportedFormat { format, .. } if *format == extension),
            "{name}: {err:?}"
        );
        let message = err.to_string();
        assert!(message.contains(&extension), "{message}");
        assert!(message.contains("format="), "{message}");
        assert!(message.contains(".format()"), "{message}");
    }
}

#[test]
fn the_format_override_reads_an_unknown_extension() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("export.dat");
    std::fs::write(&path, CSV_TEXT).unwrap();
    let report = Profiler::new()
        .format(FileFormat::Csv)
        .analyze_file(&path)
        .unwrap();
    assert_eq!(report.execution.rows_processed, 2);
}

#[test]
fn csv_names_and_no_extension_still_read_as_csv() {
    let dir = tempfile::tempdir().unwrap();
    for name in ["data.csv", "data.TSV", "data.txt", "no_extension"] {
        let path = dir.path().join(name);
        std::fs::write(&path, CSV_TEXT).unwrap();
        let report = Profiler::new().analyze_file(&path).unwrap();
        assert_eq!(report.execution.rows_processed, 2, "{name}");
    }
}

#[test]
fn a_zip_archive_named_xlsx_keeps_the_binary_input_advice() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sheet.xlsx");
    std::fs::write(&path, b"PK\x03\x04\x14\x00\x00\x00\x08\x00").unwrap();
    let err = Profiler::new().analyze_file(&path).unwrap_err();
    assert!(
        matches!(err, DataProfilerError::BinaryInput { .. }),
        "{err:?}"
    );
}
