//! Public profiler entry points (#884).
use dataprof::{CsvEncoding, DataSource, FileFormat, Profiler, StopCondition};
use std::io::{self, Read};

struct Slow(&'static [u8]);

impl Read for Slow {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = buf.len().min(1);
        self.0.read(&mut buf[..n])
    }
}

#[test]
fn one_byte_reads_preserve_metadata_and_counts() {
    let csv = b"id;name\n1;\x80\n2\n";
    let p = Profiler::new()
        .csv_encoding(CsvEncoding::Windows1252)
        .source_version("snapshot");
    let stream = p
        .analyze_reader(Slow(csv), FileFormat::Csv, "orders")
        .unwrap();
    let bytes = p.analyze_bytes(csv, FileFormat::Csv, "orders").unwrap();
    assert!(
        matches!(bytes.data_source, DataSource::Bytes{size_bytes, ref name,..} if size_bytes==csv.len() as u64 && name=="orders")
    );
    assert!(stream.data_source.is_stream());
    for r in [&stream, &bytes] {
        assert_eq!(r.execution.rows_processed, 2);
        assert_eq!(r.execution.bytes_consumed, Some(csv.len() as u64));
        assert_eq!(r.execution.ragged_row_count, Some(1));
        assert_eq!(r.column_profiles[1].null_count, 1);
        assert_eq!(r.data_source.csv_metadata().unwrap().delimiter, ";");
        let id = r.source_identity.as_ref().unwrap();
        assert_eq!(id.version.as_deref(), Some("snapshot"));
        assert_eq!(id.content_sha256.as_ref().unwrap().len(), 64);
    }
    for (format, input) in [
        (
            FileFormat::Json,
            &b"\xef\xbb\xbf[{\x22id\x22:1},null,{\x22id\x22:2}]"[..],
        ),
        (FileFormat::Jsonl, &b"{\"id\":1}\nbad\n{\"id\":2}\n"[..]),
    ] {
        let r = Profiler::new()
            .analyze_reader(Slow(input), format, "events")
            .unwrap();
        assert_eq!(r.execution.rows_processed, 2);
        assert_eq!(r.execution.error_count, 1);
        assert_eq!(r.execution.bytes_consumed, Some(input.len() as u64));
        assert_eq!(r.column_profiles[0].name, "id");
    }
}

#[test]
fn reader_errors_abort_and_unsupported_options_name_the_alternative() {
    struct Fault;
    impl Read for Fault {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("producer stopped"))
        }
    }
    for (fmt, prefix) in [
        (FileFormat::Csv, &b"a\n1\n2"[..]),
        (FileFormat::Json, &b"[{\"a\":1},{\"a\":"[..]),
        (FileFormat::Jsonl, &b"{\"a\":1}\n{\"a\":"[..]),
    ] {
        let error = Profiler::new()
            .analyze_reader(Slow(prefix).chain(Fault), fmt, "events")
            .unwrap_err();
        assert!(error.to_string().contains("producer stopped"), "{error}");
    }
    for (profiler, fmt, option) in [
        (Profiler::new(), FileFormat::Parquet, "parquet"),
        (
            Profiler::new().stop_when(StopCondition::MaxBytes(1)),
            FileFormat::Csv,
            "MaxBytes",
        ),
        (
            Profiler::new().memory_limit_mb(5),
            FileFormat::Csv,
            "memory_limit_mb",
        ),
        (
            Profiler::new().csv_encoding(CsvEncoding::Utf8),
            FileFormat::Json,
            "csv_encoding",
        ),
    ] {
        let error = profiler
            .analyze_reader(Fault, fmt, "x")
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(option) && error.contains("analyze_bytes"),
            "{error}"
        );
    }
}

#[test]
fn bytes_skip_one_wide_record_and_stop_before_the_next_error() {
    let bytes = br#"[{"a":1},{"a":18446744073709551616},{"a":2},oops]"#;
    let r = Profiler::new()
        .stop_when(StopCondition::MaxRows(2))
        .analyze_bytes(bytes, FileFormat::Json, "events")
        .unwrap();
    assert_eq!(r.execution.rows_processed, 2);
    assert_eq!(r.execution.error_count, 1);
    assert!(!r.execution.source_exhausted);
    assert!(r.source_identity.is_none());
}
