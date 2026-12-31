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
    // The row decoder of a build without `arrow` takes UTF-8 bytes only.
    let bytes =
        cfg!(feature = "arrow").then(|| p.analyze_bytes(csv, FileFormat::Csv, "orders").unwrap());
    if let Some(bytes) = &bytes {
        assert!(
            matches!(bytes.data_source, DataSource::Bytes{size_bytes, ref name,..} if size_bytes==csv.len() as u64 && name=="orders")
        );
    }
    assert!(stream.data_source.is_stream());
    for r in std::iter::once(&stream).chain(&bytes) {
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

/// Neither the position of a fault nor the byte count depends on how the
/// source cuts its reads (#1602).
#[test]
fn json_positions_and_byte_counts_ignore_read_sizes() {
    use dataprof::JsonErrorPolicy;
    let strict = Profiler::new().json_error_policy(JsonErrorPolicy::Strict);
    for (input, place) in [
        ("\u{e9}", "line 1 column 1"),
        ("\n \u{1F600}", "line 2 column 2"),
        ("{\"v\":\n\n  ", "line 3 column 2"),
        ("[{\"v\":\n\n  ", "line 3 column 2"),
        ("[{\"v\":\"\u{e9}\"},oops]", "line 1 column 12"),
    ] {
        let whole = strict.analyze_reader(input.as_bytes(), FileFormat::Json, "x");
        let slow = strict.analyze_reader(Slow(input.as_bytes()), FileFormat::Json, "x");
        for error in [whole.unwrap_err(), slow.unwrap_err()] {
            assert!(error.to_string().contains(place), "{input:?}: {error}");
        }
    }
    // `skip` names the same place when no record is left to profile (#1536).
    for (input, place) in [
        ("\u{e9}", "line 1 column 1"),
        ("  \u{e9}", "line 1 column 3"),
        ("\n \u{1F600}", "line 2 column 2"),
    ] {
        for error in [
            Profiler::new().analyze_reader(input.as_bytes(), FileFormat::Json, "x"),
            Profiler::new().analyze_reader(Slow(input.as_bytes()), FileFormat::Json, "x"),
        ] {
            let error = error.unwrap_err().to_string();
            assert!(
                error.contains("No valid JSON records") && error.contains(place),
                "{input:?}: {error}"
            );
        }
    }
    for (input, cap, consumed) in [
        ("[{\"a\":1}]", 0, 1),
        ("[{\"a\":1},{\"a\":2}]", 1, 9),
        ("{\"a\":1}", 0, 0),
        ("\u{feff}[{\"a\":1}]", 0, 4),
        ("\u{feff}[{\"a\":1}]", 1, 12),
    ] {
        let capped = Profiler::new().stop_when(StopCondition::MaxRows(cap));
        for report in [
            capped.analyze_reader(input.as_bytes(), FileFormat::Json, "x"),
            capped.analyze_reader(Slow(input.as_bytes()), FileFormat::Json, "x"),
        ] {
            let read = report.unwrap().execution.bytes_consumed;
            assert_eq!(read, Some(consumed), "{input:?} cap {cap}");
        }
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

#[cfg(feature = "arrow")]
mod batches {
    use dataprof::arrow::array::{
        ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    };
    use dataprof::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use dataprof::arrow::error::ArrowError;
    use dataprof::{
        DataProfilerError, DataSource, FileFormat, NativeType, NullValues, ProfileReport, Profiler,
        StopCondition, TruncationReason,
    };
    use std::cell::Cell;
    use std::sync::Arc;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("city", DataType::Utf8, false),
        ]))
    }

    fn batch(ids: &[Option<i64>], cities: &[&str]) -> Result<RecordBatch, ArrowError> {
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(cities.to_vec())),
            ],
        )
    }

    /// Five rows in batches of two, none and three.
    fn orders() -> Vec<Result<RecordBatch, ArrowError>> {
        vec![
            batch(&[Some(1), None], &["Rome", "NA"]),
            batch(&[], &[]),
            batch(&[Some(3), Some(3), Some(5)], &["Oslo", "Oslo", "Bern"]),
        ]
    }

    fn run(profiler: &Profiler) -> Result<ProfileReport, DataProfilerError> {
        profiler.analyze_batches(schema(), orders(), "orders")
    }

    #[test]
    fn a_reader_of_several_batches_gives_one_report() {
        let reader = RecordBatchIterator::new(orders(), schema());
        let report = Profiler::new()
            .source_version("v1")
            .analyze_batches(reader.schema(), reader, "orders")
            .unwrap();
        assert!(matches!(
            &report.data_source,
            DataSource::Stream { topic, format: Some(FileFormat::Arrow), .. } if topic == "orders"
        ));
        let version = report.source_identity.as_ref().unwrap().version.as_deref();
        assert_eq!(version, Some("v1"));
        assert_eq!(report.execution.rows_processed, 5);
        assert!(report.execution.source_exhausted);
        assert_eq!(report.execution.truncation_reason, None);
        let [id, city] = &report.column_profiles[..] else {
            panic!("two columns");
        };
        assert_eq!((id.null_count, id.unique_count), (1, Some(3)));
        assert_eq!((city.null_count, city.unique_count), (1, Some(3)));
        assert_eq!(
            id.native_type,
            Some(NativeType::new(NativeType::ARROW, "int64"))
        );
        let uniqueness = report.quality.unwrap().metrics.uniqueness.unwrap();
        assert_eq!(uniqueness.duplicate_rows, 1);
    }

    #[test]
    fn a_cap_pulls_no_further_batch() {
        for (cap, pulls) in [(0, 0), (1, 1), (2, 1), (3, 3), (5, 3)] {
            let pulled = Cell::new(0);
            let counted = orders()
                .into_iter()
                .inspect(|_| pulled.set(pulled.get() + 1));
            let report = Profiler::new()
                .stop_when(StopCondition::MaxRows(cap))
                .analyze_batches(schema(), counted, "orders")
                .unwrap();
            assert_eq!(pulled.get(), pulls, "cap {cap}");
            assert_eq!(report.execution.rows_processed as u64, cap);
            assert_eq!(report.column_profiles.len(), 2);
            assert_eq!(
                report.execution.truncation_reason,
                Some(TruncationReason::MaxRows(cap))
            );
        }
        let whole = run(&Profiler::new().stop_when(StopCondition::MaxRows(6))).unwrap();
        assert!(whole.execution.source_exhausted);
    }

    #[test]
    fn a_failed_batch_is_an_error_and_stops_the_pull() {
        let mut items = orders();
        items[1] = Err(ArrowError::IpcError("connection reset".into()));
        items.insert(
            2,
            Err(ArrowError::IpcError("pulled after a failure".into())),
        );
        let error = Profiler::new()
            .analyze_batches(schema(), items, "orders")
            .unwrap_err();
        assert_eq!(error.category(), "arrow");
        assert!(error.to_string().contains("connection reset"), "{error}");
        let source = std::error::Error::source(&error).unwrap();
        assert!(source.is::<ArrowError>());
    }

    #[test]
    fn a_source_with_no_batch_reports_its_schema() {
        let none: [Result<RecordBatch, ArrowError>; 0] = [];
        let report = Profiler::new()
            .analyze_batches(schema(), none, "orders")
            .unwrap();
        assert_eq!(report.execution.rows_processed, 0);
        assert!(report.execution.source_exhausted);
        let names: Vec<_> = report.column_profiles.iter().map(|c| &c.name).collect();
        assert_eq!(names, ["id", "city"]);
    }

    #[test]
    fn selection_null_rules_and_hints_apply() {
        let report = run(&Profiler::new()
            .columns(vec!["city".into()])
            .null_values(NullValues::replace(["Oslo"])))
        .unwrap();
        assert_eq!(report.column_profiles.len(), 1);
        assert_eq!(report.column_profiles[0].name, "city");
        assert_eq!(report.column_profiles[0].null_count, 2);

        for (profiler, name) in [
            (Profiler::new().columns(vec!["town".into()]), "town"),
            (
                Profiler::new().positive_columns(vec!["town".into()]),
                "town",
            ),
            (
                Profiler::new()
                    .columns(vec!["city".into()])
                    .positive_columns(vec!["id".into()]),
                "id",
            ),
        ] {
            let unread = std::iter::from_fn(|| -> Option<Result<RecordBatch, ArrowError>> {
                panic!("pulled before the names were checked")
            });
            let error = profiler
                .analyze_batches(schema(), unread, "orders")
                .unwrap_err();
            assert!(error.to_string().contains(name), "{error}");
        }
    }

    #[test]
    fn file_options_are_refused() {
        let wrong: Vec<_> = [
            (Profiler::new().memory_limit_mb(8), "memory_limit_mb"),
            (Profiler::new().csv_delimiter(b','), "csv_delimiter"),
            (Profiler::new().csv_flexible(true), "csv_flexible"),
            (
                Profiler::new().csv_encoding(dataprof::CsvEncoding::Utf8),
                "csv_encoding",
            ),
            (Profiler::new().content_digest(true), "content_digest"),
            (
                Profiler::new().stop_when(StopCondition::MaxBytes(1)),
                "row-limit",
            ),
        ]
        .into_iter()
        .filter(|(profiler, option)| match run(profiler) {
            Err(error) => !error.to_string().contains(option),
            Ok(_) => true,
        })
        .map(|(_, option)| option)
        .collect();
        assert!(wrong.is_empty(), "{wrong:?}");
    }

    /// The analyzer casts a column of another type, and a failed cast is a null.
    #[test]
    fn a_batch_that_breaks_the_schema_is_refused() {
        let text: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        let id: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        for (columns, message) in [
            (vec![("id", text.clone()), ("city", text.clone())], "Utf8"),
            (vec![("key", id.clone()), ("city", text.clone())], "key"),
            (vec![("id", id.clone())], "1 columns"),
        ] {
            let odd = RecordBatch::try_from_iter(columns);
            let items = [batch(&[Some(1)], &["Rome"]), odd];
            let error = Profiler::new()
                .analyze_batches(schema(), items, "orders")
                .unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }
}
