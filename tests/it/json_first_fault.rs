//! An input whose every JSON record is refused names the first fault, and a
//! JSON Lines error names the line of the file (#1536).
//!
//! The default skip policy ended in "No valid JSON records found in file" with
//! no line and no cause. Two strict errors lacked the line as well: a value
//! that is not an object gave its rank among the records, which blank lines
//! shift, and invalid UTF-8 gave no position.
//!
//! `python/tests/test_json_first_fault.py` is the Python twin.

use std::error::Error;
use std::io::{self, Read, Write};

use dataprof::{
    DataProfilerError, FileFormat, JsonErrorPolicy, JsonParserConfig, ProfileReport, Profiler,
    analyze_json_file,
};
use tempfile::NamedTempFile;

/// In the cases it stands for cell contents, which no error may repeat.
const SECRET: &str = "s3cret";
const BOUNDARY: &str = "a JSONL record must be one complete JSON value on one line";
const DOCUMENT: &str = "A JSON source must hold exactly one array or object; for one record per line use format=\"jsonl\"";

struct OneByte<'a>(&'a [u8]);

impl Read for OneByte<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = buf.len().min(1);
        self.0.read(&mut buf[..n])
    }
}

fn file(suffix: &str, input: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(input).unwrap();
    file.flush().unwrap();
    file
}

type Outcome = Result<ProfileReport, DataProfilerError>;

fn routes(
    input: &[u8],
    format: FileFormat,
    policy: JsonErrorPolicy,
) -> [(&'static str, Outcome); 4] {
    let profiler = Profiler::new().json_error_policy(policy);
    let path = file(&format!(".{format}"), input);
    [
        ("file", profiler.analyze_file(path.path())),
        (
            "bytes",
            profiler.analyze_bytes(input.to_vec(), format.clone(), "x"),
        ),
        (
            "reader",
            profiler.analyze_reader(input, format.clone(), "x"),
        ),
        (
            "one-byte reader",
            profiler.analyze_reader(OneByte(input), format, "x"),
        ),
    ]
}

/// The message of a JSON parsing error, without the text the category adds.
fn message(outcome: Outcome) -> String {
    match outcome {
        Err(DataProfilerError::JsonParsingError { message, .. }) => message,
        Err(error) => format!("another category: {error}"),
        Ok(report) => format!("profiled {} rows", report.execution.rows_processed),
    }
}

fn no_records(fault: &str) -> String {
    format!(
        "No valid JSON records found in file (every record was malformed, not a JSON object, \
         or held an integer outside the 64-bit range). First fault: {fault}"
    )
}

/// Each input holds only refused records. The strict message is the fault, and
/// the skip message ends with it. Collects every wrong case before failing.
fn check(format: FileFormat, cases: &[(&str, &str, String)]) {
    let mut wrong = Vec::new();
    for (label, input, fault) in cases {
        // The document rule closes the skip message under the JSON grammar.
        let closing = if format == FileFormat::Json && !fault.contains(DOCUMENT) {
            format!(". {DOCUMENT}")
        } else {
            String::new()
        };
        for (policy, expected) in [
            (JsonErrorPolicy::Strict, fault.clone()),
            (JsonErrorPolicy::Skip, no_records(fault) + &closing),
        ] {
            for (route, outcome) in routes(input.as_bytes(), format.clone(), policy) {
                let got = message(outcome);
                if got != expected || got.contains(SECRET) {
                    wrong.push(format!("[{label}] {policy:?} {route}: {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn json_lines_name_the_first_fault() {
    check(
        FileFormat::Jsonl,
        &[
            (
                "two objects on one line",
                "{\"id\":1}{\"id\":2}\n",
                format!("malformed JSON record on line 1, column 9: trailing characters; {BOUNDARY}"),
            ),
            (
                "syntax after blank lines, then another fault",
                "\n\r\n  \n{\"id\":\"s3cret\" \"x\":2}\nnope\n",
                "malformed JSON record on line 4, column 16: expected `,` or `}`".to_string(),
            ),
            (
                "not an object, after blank lines",
                "\n\n\"s3cret\"\n",
                "non-object JSON record on line 3: expected an object with fields to profile, found string"
                    .to_string(),
            ),
            (
                "integer outside the 64-bit range",
                "\n{\"id\":18446744073709551616}\n",
                "JSON record on line 2 holds an integer outside the 64-bit range, which would be rounded to a float and could merge distinct values; write such integers as strings to profile them"
                    .to_string(),
            ),
        ],
    );
}

#[test]
fn json_documents_name_the_first_fault() {
    check(
        FileFormat::Json,
        &[
            (
                "array of scalars",
                "\n[\n \"s3cret\", 2]",
                "non-object JSON record at position 1: expected an object with fields to profile, found string"
                    .to_string(),
            ),
            (
                "syntax in an array element",
                "\n[\n{\"id\":\"s3cret\" \"x\":2}]",
                "malformed JSON record: expected `,` or `}` at line 3 column 16".to_string(),
            ),
            (
                "records under a key, cut short",
                "\n {\"rows\":[\n{\"id\":\"s3cret\"},",
                format!("malformed JSON document: EOF while parsing a value at line 3 column 16. {DOCUMENT}"),
            ),
            (
                "JSON Lines read as a document",
                "{\"id\":1}\n{\"id\":2}\n",
                format!("malformed JSON document: trailing characters at line 2 column 1. {DOCUMENT}"),
            ),
        ],
    );
}

/// A strict error after good rows counts the lines, not the records.
#[test]
fn non_object_line_counts_blank_lines() {
    for (route, outcome) in routes(
        b"{\"id\":1}\n\n \n7\n",
        FileFormat::Jsonl,
        JsonErrorPolicy::Strict,
    ) {
        assert_eq!(
            message(outcome),
            "non-object JSON record on line 4: expected an object with fields to profile, found number",
            "{route}"
        );
    }
}

/// Detecting the grammar consumes the white space in front of the first
/// record, which still counts towards its line and column.
#[test]
fn a_detected_grammar_keeps_the_line_and_column() {
    for (input, place) in [
        (&b"\n\n  {bad}\n"[..], "line 3, column 4"),
        (b"\n\n  {\"a\":1}\n {bad}\n", "line 4, column 3"),
        (b"\n  {\"a\":\"\xff\"}\n", "line 2, column 9"),
        // The start of a longer character, held back with the line end after it.
        (b"\n  \xf0\n", "line 2, column 3"),
        (b"\n  \xf0", "line 2, column 3"),
        (b"\n \xe2\x80", "line 2, column 2"),
    ] {
        let path = file("", input);
        for policy in [JsonErrorPolicy::Skip, JsonErrorPolicy::Strict] {
            for config in [JsonParserConfig::default(), JsonParserConfig::jsonl()] {
                let config = config.with_error_policy(policy);
                // The skip policy goes on to a readable record.
                if policy == JsonErrorPolicy::Skip && input.windows(4).any(|w| w == b"{\"a\"") {
                    continue;
                }
                let error = analyze_json_file(path.path(), &config).unwrap_err();
                assert!(error.to_string().contains(place), "{place}: {error}");
            }
        }
    }
}

/// It stays an I/O error under both policies, as before.
#[test]
fn invalid_utf8_names_its_line() {
    for (format, input, place) in [
        (
            FileFormat::Jsonl,
            &b"{\"id\":1}\n\n{\"\xc3\xa9\":\"s3cret\xff\"}\n"[..],
            "line 3, column 13",
        ),
        (
            FileFormat::Json,
            b"\n {\n\"\xc3\xa9\":\"s3cret\xff\"}",
            "line 3, column 12",
        ),
        (FileFormat::Jsonl, b"\n  \xf0\n", "line 2, column 3"),
        (FileFormat::Json, b"\n  \xf0\n", "line 2, column 3"),
    ] {
        for policy in [JsonErrorPolicy::Skip, JsonErrorPolicy::Strict] {
            for (route, outcome) in routes(input, format.clone(), policy) {
                let error = outcome.unwrap_err();
                let DataProfilerError::IoError { message, .. } = &error else {
                    panic!("{format} {route}: {error}");
                };
                assert_eq!(
                    *message,
                    format!("stream did not contain valid UTF-8 on {place}"),
                    "{format} {route}"
                );
                let source = error.source().and_then(|e| e.downcast_ref::<io::Error>());
                assert_eq!(source.unwrap().kind(), io::ErrorKind::InvalidData);
                // The raw bytes are not reachable through `Debug` either.
                assert!(!format!("{error:?}").contains("115, 51, 99"), "{error:?}");
            }
        }
    }
}

#[test]
fn the_decoder_error_stays_the_source() {
    for policy in [JsonErrorPolicy::Skip, JsonErrorPolicy::Strict] {
        for (route, outcome) in routes(b"{bad}\n", FileFormat::Jsonl, policy) {
            let error = outcome.unwrap_err();
            let source = error.source().expect(route);
            assert!(source.is::<serde_json::Error>(), "{route}: {source}");
        }
    }
}

/// A row anywhere means a profile: the first fault is not raised.
#[test]
fn a_later_row_still_profiles() {
    for (input, format) in [
        (&b"{bad}\n{\"id\":1}\n"[..], FileFormat::Jsonl),
        (b"[7,{\"id\":1}]", FileFormat::Json),
    ] {
        for (route, outcome) in routes(input, format, JsonErrorPolicy::Skip) {
            let execution = outcome.expect(route).execution;
            assert_eq!(
                (execution.rows_processed, execution.error_count),
                (1, 1),
                "{route}"
            );
        }
    }
}

/// No column was read, so an option that names one must not take the blame.
#[test]
fn a_named_column_does_not_hide_the_fault() {
    for (input, format, place) in [
        (&b"\n\n7\n"[..], FileFormat::Jsonl, "on line 3"),
        (b"[7]", FileFormat::Json, "at position 1"),
    ] {
        let profiler = Profiler::new().columns(vec!["a".to_string()]);
        let error = profiler.analyze_bytes(input.to_vec(), format, "x");
        let error = message(error);
        assert!(
            error.contains(&format!("First fault: non-object JSON record {place}")),
            "{error}"
        );
    }
}
