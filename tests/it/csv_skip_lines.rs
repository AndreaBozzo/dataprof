//! `csv_skip_lines` reads a CSV from past the lines an export writes above its
//! header, on every CSV route, and reports positions in the whole source
//! (#1510).
//!
//! `python/tests/test_csv_skip_lines.py` is the Python twin.

use std::io::{self, Cursor, Read, Write};

use dataprof::{
    CsvEncoding, CsvParserConfig, DataProfilerError, FileFormat, MetricPack, NullValues,
    ProfileReport, Profiler, StopCondition, analyze_csv_file,
};
use tempfile::NamedTempFile;

const BODY: &str = "id;amount\n1;10,5\n2;7,25\n3;\n";

fn file(data: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(data).unwrap();
    file.flush().unwrap();
    file
}

type Outcome = Result<ProfileReport, DataProfilerError>;
type Setting = fn(Profiler) -> Profiler;

/// Every route a `Profiler` reads CSV on.
fn routes(profiler: &Profiler, data: &[u8]) -> Vec<(&'static str, Outcome)> {
    vec![
        ("file", profiler.analyze_file(file(data).path())),
        (
            "bytes",
            profiler.analyze_bytes(data.to_vec(), FileFormat::Csv, "b"),
        ),
        (
            "reader",
            profiler.analyze_reader(Cursor::new(data), FileFormat::Csv, "r"),
        ),
    ]
}

/// What the profile says of the data: everything but source and execution.
fn content(report: &ProfileReport) -> serde_json::Value {
    let mut value = serde_json::to_value(report).unwrap();
    let object = value.as_object_mut().unwrap();
    for key in [
        "id",
        "timestamp",
        "data_source",
        "source_identity",
        "execution",
    ] {
        object.remove(key);
    }
    value
}

#[test]
fn a_preamble_is_not_part_of_the_table_on_any_route() {
    // Each preamble with the lines it takes: a delimiter candidate, a quote
    // that never closes, blank lines, other line ends, more than one buffer.
    let long = format!("{}\n", "x,".repeat(20_000));
    let preambles: [(&str, u64); 9] = [
        ("# exported 2026-12-05T10:00:00Z\n", 1),
        ("# a, b, c, License: x\n", 1),
        ("say \"hi\nand; more\n", 2),
        ("\n\n", 2),
        ("title\r\n\r\n", 2),
        ("title\r", 1),
        ("\u{feff}# title\n", 1),
        ("# title\n\u{feff}", 1),
        (&long, 1),
    ];
    let mut wrong = Vec::new();
    for flexible in [true, false] {
        let plain = || Profiler::new().csv_flexible(flexible);
        let expected = content(&plain().analyze_file(file(BODY.as_bytes()).path()).unwrap());
        for (preamble, lines) in &preambles {
            let data = format!("{preamble}{BODY}");
            let profiler = plain().csv_skip_lines(*lines);
            for (route, outcome) in routes(&profiler, data.as_bytes()) {
                let label = format!("{route}, flexible {flexible}, {:.20?}", preamble);
                let report = match outcome {
                    Ok(report) => report,
                    Err(error) => {
                        wrong.push(format!("{label}: {error}"));
                        continue;
                    }
                };
                if content(&report) != expected {
                    wrong.push(format!("{label}: the profile differs"));
                }
                let recorded = report.data_source.csv_metadata().and_then(|m| m.skip_lines);
                if recorded != Some(*lines) {
                    wrong.push(format!("{label}: recorded {recorded:?}"));
                }
                if report.execution.bytes_consumed != Some(data.len() as u64) {
                    wrong.push(format!(
                        "{label}: {:?} of {} bytes",
                        report.execution.bytes_consumed,
                        data.len()
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_row_reader_of_the_csv_crate_skips_too() {
    let config = CsvParserConfig::default().skip_lines(1);
    let report =
        analyze_csv_file(file(format!("# a,b\n{BODY}").as_bytes()).path(), &config).unwrap();
    let names: Vec<_> = report.column_profiles.iter().map(|c| &c.name).collect();
    assert_eq!(names, ["id", "amount"]);
    assert_eq!(report.execution.rows_processed, 3);
    let metadata = report.data_source.csv_metadata().unwrap();
    assert_eq!(metadata.skip_lines, Some(1));
}

/// The digest identifies the file, so it does not depend on what was skipped.
#[test]
fn the_digest_covers_the_whole_source() {
    let data = format!("# title\n{BODY}");
    let digest = |profiler: Profiler, route: usize| {
        let (name, outcome) = routes(&profiler, data.as_bytes()).swap_remove(route);
        (
            name,
            outcome.unwrap().source_identity.unwrap().content_sha256,
        )
    };
    for route in 0..3 {
        let skipped = digest(Profiler::new().csv_skip_lines(1), route);
        assert!(skipped.1.is_some(), "{skipped:?}");
        assert_eq!(skipped, digest(Profiler::new(), route));
    }
}

#[test]
fn nothing_is_skipped_or_recorded_by_default() {
    let data = BODY.as_bytes();
    for profiler in [Profiler::new(), Profiler::new().csv_skip_lines(0)] {
        for (route, outcome) in routes(&profiler, data) {
            let report = outcome.unwrap();
            assert_eq!(report.execution.rows_processed, 3, "{route}");
            let json = serde_json::to_string(&report).unwrap();
            assert!(!json.contains("skip_lines"), "{route}");
        }
    }
}

/// Fewer lines than asked for leaves an empty source, never an error or a row.
#[test]
fn skipping_past_the_end_reads_an_empty_source() {
    for (route, outcome) in routes(&Profiler::new().csv_skip_lines(9), BODY.as_bytes()) {
        let report = outcome.unwrap_or_else(|error| panic!("{route}: {error}"));
        assert_eq!(report.execution.rows_processed, 0, "{route}");
        assert!(report.column_profiles.is_empty(), "{route}");
    }
}

/// The passes that run only for some files: the pre-scan of a row cap or of a
/// record wider than the header, and the tracker of short records.
#[test]
fn the_extra_passes_start_past_the_preamble() {
    let body = "a,b,c\n1,2,3\n4\n5,6,7,8\n9,,1\n";
    let data = format!("# x,y\n{body}");
    let mut wrong = Vec::new();
    let settings: [(&str, Setting); 4] = [
        ("wide record", |p| p),
        ("row cap", |p| p.stop_when(StopCondition::MaxRows(2))),
        ("blank kept", |p| p.null_values(NullValues::replace(["NA"]))),
        ("latin-1", |p| p.csv_encoding(CsvEncoding::Latin1)),
    ];
    for (setting, apply) in settings {
        let plain = || apply(Profiler::new());
        for ((route, got), (_, want)) in routes(&plain().csv_skip_lines(1), data.as_bytes())
            .into_iter()
            .zip(routes(&plain(), body.as_bytes()))
        {
            let (got, want) = (got.unwrap(), want.unwrap());
            if content(&got) != content(&want)
                || got.execution.ragged_row_count != want.execution.ragged_row_count
                || got.execution.source_exhausted != want.execution.source_exhausted
            {
                wrong.push(format!("{setting}, {route}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A byte limit is measured against the source, preamble included, and the
/// width pre-scan of a file with a wide record stops at the same place.
#[test]
fn a_byte_limit_counts_the_skipped_bytes() {
    let preamble = format!("{}\n", "é".repeat(40_000));
    let mut body = String::from("a,b\n1,2,3\n");
    for row in 0..60_000 {
        body.push_str(&format!("{row},x\n"));
    }
    for encoding in [CsvEncoding::Utf8, CsvEncoding::Latin1] {
        let run = |data: &str, limit: usize, lines| {
            Profiler::new()
                .csv_encoding(encoding)
                .csv_skip_lines(lines)
                .stop_when(StopCondition::MaxBytes(limit as u64))
                .analyze_bytes(data.to_string(), FileFormat::Csv, "b")
                .unwrap()
        };
        let report = run(&format!("{preamble}{body}"), preamble.len() + 200_000, 1);
        assert!(!report.execution.source_exhausted, "{encoding:?}");
        assert_eq!(report.execution.ragged_row_count, Some(1), "{encoding:?}");
        let read = report.execution.bytes_consumed.unwrap();
        assert!(
            read >= (preamble.len() + 200_000) as u64 && read < (preamble.len() + 400_000) as u64,
            "{encoding:?}: {read}"
        );
    }
}

#[test]
fn errors_give_the_position_in_the_whole_source() {
    let mut wrong = Vec::new();
    let mut check = |label: &str, data: &[u8], profiler: Profiler, wanted: &[&str]| {
        for (route, outcome) in routes(&profiler.csv_skip_lines(2), data) {
            let error = outcome.expect_err(label).to_string();
            for want in wanted {
                if !error.contains(want) {
                    wrong.push(format!("{label}, {route}: no {want:?} in {error}"));
                }
            }
        }
    };
    let ragged = b"# t\n\na,b\n1,2\n3\n";
    check(
        "ragged",
        ragged,
        Profiler::new().csv_flexible(false),
        &["line 5", "byte: 13"],
    );
    check(
        "ragged, latin-1",
        ragged,
        Profiler::new()
            .csv_flexible(false)
            .csv_encoding(CsvEncoding::Latin1),
        &["line 5", "byte: 13"],
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // The preamble holds a Latin-1 byte of its own, which is not the fault.
    for data in [
        &b"# caf\xe9\n\na,b\n1,\xe9\n"[..],
        &b"# caf\xe9\n\na,\xe9\n1,2\n"[..],
    ] {
        let fault = data.iter().rposition(|byte| *byte == 0xe9).unwrap();
        let profiler = Profiler::new().csv_skip_lines(2);
        for (route, outcome) in routes(&profiler, data).into_iter().take(2) {
            let error = outcome.expect_err(route).to_string();
            assert!(
                error.contains(&format!("offset {fault}")),
                "{route}: {error}"
            );
        }
    }
    // Skipped bytes are never decoded.
    let latin_preamble = b"# caf\xe9\na,b\n1,2\n";
    for (route, outcome) in routes(&Profiler::new().csv_skip_lines(1), latin_preamble) {
        assert_eq!(outcome.expect(route).execution.rows_processed, 1, "{route}");
    }
}

#[test]
fn input_that_is_not_csv_refuses_the_option() {
    let profiler = Profiler::new().csv_skip_lines(1);
    let json = b"{\"a\": 1}\n".to_vec();
    let bytes = profiler.analyze_bytes(json.clone(), FileFormat::Jsonl, "j");
    let reader = profiler.analyze_reader(Cursor::new(json), FileFormat::Jsonl, "j");
    for outcome in [bytes, reader] {
        let error = outcome.unwrap_err().to_string();
        assert!(error.contains("csv_skip_lines"), "{error}");
    }
}

fn marked_text(text: &str, encoding: &str) -> Vec<u8> {
    let text = format!("\u{feff}{text}");
    match encoding {
        "utf-16le" => text.encode_utf16().flat_map(u16::to_le_bytes).collect(),
        "utf-16be" => text.encode_utf16().flat_map(u16::to_be_bytes).collect(),
        "utf-32le" => text
            .chars()
            .map(u32::from)
            .flat_map(u32::to_le_bytes)
            .collect(),
        "utf-32be" => text
            .chars()
            .map(u32::from)
            .flat_map(u32::to_be_bytes)
            .collect(),
        _ => unreachable!("{encoding}"),
    }
}

#[test]
fn marked_csv_is_refused_before_skipping() {
    let mut wrong = Vec::new();
    for (encoding, offset) in [
        ("utf-16le", 0),
        ("utf-16be", 0),
        ("utf-32le", 0),
        ("utf-32be", 2),
    ] {
        let expected =
            format!("looks like {encoding}; first invalid UTF-8 byte at offset {offset}");
        for end in ["\n", "\r\n", "\r"] {
            let text = ["# export", "# date", "id,amount", "1,100", "2,200", ""].join(end);
            let data = marked_text(&text, encoding);
            let source = file(&data);
            let label = source.path().to_str().unwrap();
            let mut check = |route, skip, threads, schema_only, outcome: Outcome| {
                let observed = match outcome {
                    Err(DataProfilerError::EncodingError {
                        path,
                        detail,
                        guess,
                    }) if path == label && detail == expected && guess == encoding => return,
                    Err(error) => format!("{error:?}"),
                    Ok(report) => format!("profiled {} rows", report.execution.rows_processed),
                };
                wrong.push(format!(
                    "{encoding} {end:?}, {route}, skip {skip}, threads {threads}, schema only {schema_only}: {observed}"
                ));
            };
            for skip in [0, 1, 2, 20] {
                check(
                    "csv crate file",
                    skip,
                    1,
                    false,
                    analyze_csv_file(source.path(), &CsvParserConfig::default().skip_lines(skip)),
                );
                for threads in [1, 3] {
                    for schema_only in [false, true] {
                        let mut profiler = Profiler::new().threads(threads);
                        if schema_only {
                            profiler = profiler.metric_packs(vec![MetricPack::Schema]);
                        }
                        if skip > 0 {
                            profiler = profiler.csv_skip_lines(skip);
                        }
                        check(
                            "file",
                            skip,
                            threads,
                            schema_only,
                            profiler.analyze_file(source.path()),
                        );
                        check(
                            "bytes",
                            skip,
                            threads,
                            schema_only,
                            profiler.analyze_bytes(data.clone(), FileFormat::Csv, label),
                        );
                        let reader = ShortReader {
                            inner: Cursor::new(data.as_slice()),
                            interrupt_at: None,
                        };
                        check(
                            "reader",
                            skip,
                            threads,
                            schema_only,
                            profiler.analyze_reader(reader, FileFormat::Csv, label),
                        );
                    }
                }
            }
            check(
                "configured delimiter",
                1,
                1,
                false,
                Profiler::new()
                    .csv_delimiter(b',')
                    .csv_encoding(CsvEncoding::Utf8)
                    .csv_skip_lines(1)
                    .analyze_reader(data.as_slice(), FileFormat::Csv, label),
            );
            check(
                "configured file delimiter",
                1,
                1,
                false,
                Profiler::new()
                    .csv_delimiter(b',')
                    .csv_skip_lines(1)
                    .analyze_file(source.path()),
            );
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

struct ShortReader<'a> {
    inner: Cursor<&'a [u8]>,
    interrupt_at: Option<u64>,
}

impl Read for ShortReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.interrupt_at == Some(self.inner.position()) {
            self.interrupt_at = None;
            return Err(io::ErrorKind::Interrupted.into());
        }
        let len = buf.len().min(1);
        self.inner.read(&mut buf[..len])
    }
}

#[test]
fn an_interruption_before_the_lf_of_a_skipped_crlf_is_retried() {
    let reader = ShortReader {
        inner: Cursor::new(b"# title\r\nid,amount\n1,100\n"),
        interrupt_at: Some(b"# title\r".len() as u64),
    };
    let report = Profiler::new()
        .csv_skip_lines(1)
        .analyze_reader(reader, FileFormat::Csv, "interrupted")
        .unwrap();
    assert_eq!(report.execution.rows_processed, 1);
    assert_eq!(report.column_profiles[0].name, "id");
    // The following line starts past the LF, including in the byte position.
    let data = b"# title\r\nid,amount\n1,100\n2\n";
    let reader = ShortReader {
        inner: Cursor::new(data),
        interrupt_at: Some(8),
    };
    let error = Profiler::new()
        .csv_skip_lines(1)
        .csv_flexible(false)
        .analyze_reader(reader, FileFormat::Csv, "interrupted")
        .unwrap_err();
    assert!(error.to_string().contains("line 4, byte: 25"), "{error}");
}
