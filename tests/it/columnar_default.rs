//! `auto` reads CSV on the columnar engine, which reports progress, honours
//! `MaxBytes` and records `bytes_consumed` (#1567).
//!
//! The incremental engine was the default for every CSV under 20 columns, and
//! the only one that reported progress, evaluated a byte limit or recorded the
//! bytes it read. The columnar engine now does all three, so `auto` picks it,
//! and the report is the one the incremental engine returns for the same file,
//! `execution` aside.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dataprof::{
    CsvParserConfig, EngineType, NullValues, ProfileReport, Profiler, ProgressEvent,
    SamplingStrategy, StopCondition, TruncationReason,
};
use dataprof_engines::adaptive::AdaptiveProfiler;
use dataprof_engines::columnar::ArrowProfiler;
use dataprof_engines::streaming::IncrementalProfiler;
use serde_json::Value;
use tempfile::NamedTempFile;

fn csv_file(bytes: impl AsRef<[u8]>) -> NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(bytes.as_ref()).unwrap();
    file.flush().unwrap();
    file
}

fn len(file: &NamedTempFile) -> u64 {
    std::fs::metadata(file.path()).unwrap().len()
}

/// The report as JSON, without the `execution` block that names the engine and
/// the identifier and clock every run draws afresh.
fn without_execution(report: &ProfileReport) -> Value {
    let mut doc = serde_json::to_value(report).unwrap();
    let fields = doc.as_object_mut().unwrap();
    for field in ["execution", "id", "timestamp"] {
        fields.remove(field);
    }
    doc
}

/// Where two documents first differ, as a path and the two values.
fn first_difference(left: &Value, right: &Value) -> String {
    fn walk(path: &str, left: &Value, right: &Value) -> Option<String> {
        match (left, right) {
            (Value::Object(a), Value::Object(b)) => {
                for key in a.keys().chain(b.keys()) {
                    let found = walk(
                        &format!("{path}/{key}"),
                        a.get(key).unwrap_or(&Value::Null),
                        b.get(key).unwrap_or(&Value::Null),
                    );
                    if found.is_some() {
                        return found;
                    }
                }
                None
            }
            (Value::Array(a), Value::Array(b)) if a.len() == b.len() => a
                .iter()
                .zip(b)
                .enumerate()
                .find_map(|(index, (a, b))| walk(&format!("{path}/{index}"), a, b)),
            _ if left == right => None,
            _ => Some(format!("{path}: {left} vs {right}")),
        }
    }
    walk("", left, right).unwrap_or_else(|| "equal".to_string())
}

/// 3 columns, enough rows for three batches of the default 8192.
fn long_csv() -> NamedTempFile {
    let mut text = String::from("id,amount,label\n");
    for i in 0..20_000 {
        text.push_str(&format!("{i},{},row-{i}\n", i % 97));
    }
    csv_file(text)
}

fn fixtures() -> Vec<(&'static str, Vec<u8>)> {
    let mut wide = (0..30)
        .map(|c| format!("c{c}"))
        .collect::<Vec<_>>()
        .join(",");
    wide.push('\n');
    for r in 0..60 {
        let row = (0..30)
            .map(|c| {
                if c % 3 == 0 {
                    format!("{}", r * c)
                } else {
                    format!("v{}", (r + c) % 7)
                }
            })
            .collect::<Vec<_>>()
            .join(",");
        wide.push_str(&row);
        wide.push('\n');
    }
    vec![
        (
            "narrow",
            b"id,name,score\n1,Ada,9.5\n2,Grace,8\n3,,7.25\n4,Linus,\n".to_vec(),
        ),
        ("wide", wide.into_bytes()),
        (
            "quoted",
            b"id,note\n1,\"a, b\"\n2,\"line one\nline two\"\n3,\"say \"\"hi\"\"\"\n4,plain\n"
                .to_vec(),
        ),
        ("ragged", b"a,b,c\n1,2,3\n4,5\n6,7,8,9\n10,11,12\n".to_vec()),
        ("bom", b"\xEF\xBB\xBFa,b\n1,2\n3,4\n5,\n".to_vec()),
        (
            "semicolon, detected",
            b"id;name;score\n1;Ada;9.5\n2;Grace;8\n".to_vec(),
        ),
        ("blank lines", b"a,b\n\n1,2\n\n3,4\n".to_vec()),
        ("header only", b"a,b,c\n".to_vec()),
    ]
}

#[test]
fn auto_reports_the_incremental_engines_profile_on_the_columnar_engine() {
    let mut wrong = Vec::new();
    for (label, bytes) in fixtures() {
        let file = csv_file(&bytes);
        let auto = Profiler::new().analyze_file(file.path()).unwrap();
        let incremental = Profiler::new()
            .engine(EngineType::Incremental)
            .analyze_file(file.path())
            .unwrap();
        if auto.execution.engine.as_deref() != Some("columnar") {
            wrong.push(format!("{label}: auto ran on {:?}", auto.execution.engine));
        }
        if incremental.execution.engine.as_deref() != Some("incremental") {
            wrong.push(format!(
                "{label}: incremental ran on {:?}",
                incremental.execution.engine
            ));
        }
        if without_execution(&auto) != without_execution(&incremental) {
            wrong.push(format!(
                "{label}: the reports differ at {}",
                first_difference(&without_execution(&auto), &without_execution(&incremental))
            ));
        }
        for (field, a, i) in [
            (
                "rows",
                auto.execution.rows_processed,
                incremental.execution.rows_processed,
            ),
            (
                "ragged",
                auto.execution.ragged_row_count.unwrap_or(0),
                incremental.execution.ragged_row_count.unwrap_or(0),
            ),
        ] {
            if a != i {
                wrong.push(format!("{label}: {field} {a} vs {i}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn auto_and_incremental_agree_without_a_header_row() {
    let file = csv_file("1,Ada,9.5\n2,Grace,8\n3,,7.25\n");
    let config = CsvParserConfig::default().has_header(false);
    let incremental = IncrementalProfiler::new().csv_config(config.clone());
    let expected = incremental.analyze_file(file.path()).unwrap();
    let auto = AdaptiveProfiler::from_engines(incremental)
        .with_arrow_engine(ArrowProfiler::new().csv_config(config))
        .analyze_csv_file(file.path())
        .unwrap();

    assert_eq!(auto.execution.engine.as_deref(), Some("columnar"));
    assert_eq!(auto.execution.rows_processed, 3);
    assert_eq!(auto.column_profiles[0].name, "column_0");
    assert_eq!(
        first_difference(&without_execution(&auto), &without_execution(&expected)),
        "equal"
    );
}

#[test]
fn auto_and_incremental_agree_on_null_values_and_strict_parsing() {
    let file = csv_file("id,v\n1,NA\n2,-\n3,x\n4,\n");
    let run = |engine| {
        Profiler::new()
            .engine(engine)
            .null_values(NullValues::add(["NA", "-"]))
            .analyze_file(file.path())
            .unwrap()
    };
    let auto = run(EngineType::Auto);
    assert_eq!(auto.execution.engine.as_deref(), Some("columnar"));
    assert_eq!(auto.column_profiles[1].null_count, 3);
    assert_eq!(
        first_difference(
            &without_execution(&auto),
            &without_execution(&run(EngineType::Incremental))
        ),
        "equal"
    );

    let ragged = csv_file("a,b,c\n1,2,3\n4,5\n");
    for engine in [EngineType::Auto, EngineType::Incremental] {
        let error = Profiler::new()
            .engine(engine)
            .csv_flexible(false)
            .analyze_file(ragged.path())
            .expect_err("strict parsing refuses a short record");
        assert!(error.to_string().contains("field"), "{engine:?}: {error}");
    }
}

/// A vocabulary that keeps blank fields as values is one the columnar engine
/// cannot apply, so `auto` hands it to the incremental one.
#[test]
fn auto_keeps_a_vocabulary_that_counts_blanks_on_the_incremental_engine() {
    let file = csv_file("id,v\n1,NA\n2,\n3,x\n");
    let report = Profiler::new()
        .null_values(NullValues::replace(["NA"]))
        .analyze_file(file.path())
        .unwrap();
    assert_eq!(report.execution.engine.as_deref(), Some("incremental"));
}

#[test]
fn auto_sends_what_only_the_incremental_engine_applies_to_it() {
    let file = long_csv();
    for (label, profiler) in [
        (
            "sampling",
            Profiler::new().sampling(SamplingStrategy::Systematic { interval: 2 }),
        ),
        (
            "schema stability",
            Profiler::new().stop_when(StopCondition::SchemaStable {
                consecutive_stable_rows: 100,
            }),
        ),
        (
            "memory pressure",
            Profiler::new().stop_when(StopCondition::MemoryPressure(0.9)),
        ),
        (
            "an explicit chunk size",
            Profiler::new().chunk_size(dataprof::ChunkSize::Fixed(4096)),
        ),
    ] {
        let report = profiler.analyze_file(file.path()).unwrap();
        assert_eq!(
            report.execution.engine.as_deref(),
            Some("incremental"),
            "{label}"
        );
    }
}

#[test]
fn the_columnar_engine_still_refuses_what_it_cannot_evaluate() {
    let file = long_csv();
    for (label, profiler) in [
        (
            "schema stability",
            Profiler::new().stop_when(StopCondition::SchemaStable {
                consecutive_stable_rows: 100,
            }),
        ),
        (
            "memory pressure",
            Profiler::new().stop_when(StopCondition::MemoryPressure(0.9)),
        ),
        (
            "a mixed condition",
            Profiler::new().stop_when(StopCondition::Any(vec![
                StopCondition::MaxBytes(10_000),
                StopCondition::ConfidenceThreshold(0.5),
            ])),
        ),
        (
            "sampling",
            Profiler::new().sampling(SamplingStrategy::Systematic { interval: 2 }),
        ),
    ] {
        let error = profiler
            .engine(EngineType::Columnar)
            .analyze_file(file.path())
            .expect_err(label);
        assert!(
            matches!(
                error,
                dataprof::DataProfilerError::InvalidConfiguration { .. }
            ),
            "{label}: {error}"
        );
    }
}

#[test]
fn a_complete_columnar_scan_consumed_the_whole_file() {
    let file = long_csv();
    for engine in [
        EngineType::Auto,
        EngineType::Columnar,
        EngineType::Incremental,
    ] {
        let report = Profiler::new()
            .engine(engine)
            .analyze_file(file.path())
            .unwrap();
        assert_eq!(report.execution.rows_processed, 20_000, "{engine:?}");
        assert_eq!(
            report.execution.bytes_consumed,
            Some(len(&file)),
            "{engine:?}"
        );
        assert!(report.execution.source_exhausted, "{engine:?}");
    }
}

#[test]
fn a_byte_limit_stops_the_columnar_scan_and_names_itself() {
    let file = long_csv();
    let limit = 10_000;
    let run = |engine| {
        Profiler::new()
            .engine(engine)
            .stop_when(StopCondition::MaxBytes(limit))
            .analyze_file(file.path())
            .unwrap()
    };
    for engine in [EngineType::Auto, EngineType::Columnar] {
        let report = run(engine);
        let execution = &report.execution;
        assert_eq!(execution.engine.as_deref(), Some("columnar"), "{engine:?}");
        assert_eq!(
            execution.truncation_reason,
            Some(TruncationReason::MaxBytes(limit)),
            "{engine:?}"
        );
        assert!(!execution.source_exhausted, "{engine:?}");
        assert!(execution.rows_processed > 0 && execution.rows_processed < 20_000);
        let consumed = execution.bytes_consumed.expect("bytes read are recorded");
        assert!(
            consumed >= limit && consumed < len(&file),
            "{engine:?}: {consumed} bytes of {}",
            len(&file)
        );
        // The bytes counted cover at least the records profiled, header included.
        let text = std::fs::read_to_string(file.path()).unwrap();
        let profiled: usize = text
            .split_inclusive('\n')
            .take(execution.rows_processed + 1)
            .map(str::len)
            .sum();
        assert!(consumed as usize >= profiled, "{engine:?}");
    }
    // The incremental engine stops on the same limit, a record after it.
    let incremental = run(EngineType::Incremental);
    assert_eq!(
        incremental.execution.truncation_reason,
        Some(TruncationReason::MaxBytes(limit))
    );
}

#[test]
fn byte_and_row_limits_compose_on_the_columnar_engine() {
    let file = long_csv();
    let profile = |condition: StopCondition| {
        Profiler::new()
            .stop_when(condition)
            .analyze_file(file.path())
            .unwrap()
            .execution
    };

    let rows_first = profile(StopCondition::Any(vec![
        StopCondition::MaxRows(100),
        StopCondition::MaxBytes(100_000_000),
    ]));
    assert_eq!(rows_first.rows_processed, 100);
    assert_eq!(
        rows_first.truncation_reason,
        Some(TruncationReason::MaxRows(100))
    );

    let bytes_first = profile(StopCondition::Any(vec![
        StopCondition::MaxRows(1_000_000),
        StopCondition::MaxBytes(10_000),
    ]));
    assert!(bytes_first.rows_processed < 20_000);
    assert_eq!(
        bytes_first.truncation_reason,
        Some(TruncationReason::MaxBytes(10_000))
    );

    // `All` waits for both: the rows are met after the first batch and so
    // are the bytes.
    let both = profile(StopCondition::All(vec![
        StopCondition::MaxBytes(10_000),
        StopCondition::MaxRows(50),
    ]));
    assert!(!both.source_exhausted);
    assert!(both.rows_processed >= 50 && both.rows_processed < 20_000);

    // A limit the file never reaches is no truncation.
    let loose = profile(StopCondition::MaxBytes(1_000_000_000));
    assert!(loose.source_exhausted);
    assert_eq!(loose.truncation_reason, None);
    assert_eq!(loose.bytes_consumed, Some(len(&file)));
}

/// A byte limit met by the batch that also ends the file truncates nothing.
#[test]
fn a_byte_limit_met_on_the_last_batch_is_not_a_truncation() {
    let file = csv_file("a,b\n1,2\n3,4\n");
    let report = Profiler::new()
        .stop_when(StopCondition::MaxBytes(3))
        .analyze_file(file.path())
        .unwrap();
    assert_eq!(report.execution.engine.as_deref(), Some("columnar"));
    assert_eq!(report.execution.rows_processed, 2);
    assert!(report.execution.source_exhausted);
    assert_eq!(report.execution.truncation_reason, None);
    assert_eq!(report.execution.bytes_consumed, Some(len(&file)));
}

fn with_events(profiler: Profiler, path: &std::path::Path) -> (ProfileReport, Vec<ProgressEvent>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    let report = profiler
        .progress_interval(Duration::ZERO)
        .on_progress(move |event| sink.lock().unwrap().push(event))
        .analyze_file(path)
        .unwrap();
    let events = events.lock().unwrap().clone();
    (report, events)
}

fn kinds(events: &[ProgressEvent]) -> Vec<&'static str> {
    events
        .iter()
        .map(|event| match event {
            ProgressEvent::Started { .. } => "started",
            ProgressEvent::SchemaDetected { .. } => "schema",
            ProgressEvent::ChunkProcessed { .. } => "chunk",
            ProgressEvent::Finished { .. } => "finished",
            ProgressEvent::Warning { .. } => "warning",
        })
        .collect()
}

#[test]
fn a_columnar_run_reports_a_chunk_per_batch_and_totals_that_match_the_report() {
    let file = long_csv();
    for engine in [EngineType::Auto, EngineType::Columnar] {
        let (report, events) = with_events(Profiler::new().engine(engine), file.path());
        assert_eq!(report.execution.engine.as_deref(), Some("columnar"));

        let kinds = kinds(&events);
        assert_eq!(kinds.first(), Some(&"started"), "{engine:?}: {kinds:?}");
        assert_eq!(kinds.last(), Some(&"finished"), "{engine:?}: {kinds:?}");
        assert_eq!(kinds.iter().filter(|k| **k == "started").count(), 1);
        assert_eq!(kinds.iter().filter(|k| **k == "schema").count(), 1);
        // 20 000 rows in batches of 8192.
        assert_eq!(
            kinds.iter().filter(|k| **k == "chunk").count(),
            3,
            "{kinds:?}"
        );

        let Some(ProgressEvent::Started {
            estimated_total_bytes,
            ..
        }) = events.first()
        else {
            unreachable!()
        };
        assert_eq!(*estimated_total_bytes, Some(len(&file)));

        let mut rows = 0;
        for event in &events {
            if let ProgressEvent::ChunkProcessed {
                rows_processed,
                bytes_consumed,
                ..
            } = event
            {
                assert!(*rows_processed > rows, "rows only grow: {events:?}");
                rows = *rows_processed;
                assert!(*bytes_consumed <= len(&file));
            }
        }
        assert_eq!(rows, 20_000);

        let Some(ProgressEvent::Finished {
            total_rows,
            total_bytes,
            truncated,
            ..
        }) = events.last()
        else {
            unreachable!()
        };
        assert_eq!(*total_rows, report.execution.rows_processed);
        assert_eq!(Some(*total_bytes), report.execution.bytes_consumed);
        assert_eq!(*total_bytes, len(&file));
        assert!(!truncated);
    }
}

#[test]
fn a_truncated_columnar_run_finishes_with_the_rows_and_bytes_it_read() {
    let file = long_csv();
    let (report, events) = with_events(
        Profiler::new().stop_when(StopCondition::MaxBytes(10_000)),
        file.path(),
    );
    assert_eq!(report.execution.engine.as_deref(), Some("columnar"));
    assert!(!report.execution.source_exhausted);
    let Some(ProgressEvent::Finished {
        total_rows,
        total_bytes,
        truncated,
        ..
    }) = events.last()
    else {
        panic!("no terminal event: {events:?}");
    };
    assert_eq!(*total_rows, report.execution.rows_processed);
    assert_eq!(Some(*total_bytes), report.execution.bytes_consumed);
    assert!(*truncated);
    assert_eq!(kinds(&events).iter().filter(|k| **k == "chunk").count(), 1);
}

/// Both CSV engines send the same events in the same order.
#[test]
fn the_columnar_and_incremental_engines_send_the_same_kinds_of_events() {
    let file = long_csv();
    let (columnar, columnar_events) = with_events(Profiler::new(), file.path());
    let (incremental, incremental_events) =
        with_events(Profiler::new().engine(EngineType::Incremental), file.path());
    assert_eq!(columnar.execution.engine.as_deref(), Some("columnar"));
    assert_eq!(incremental.execution.engine.as_deref(), Some("incremental"));

    let shape = |events: &[ProgressEvent]| {
        let mut kinds = kinds(events);
        kinds.dedup();
        kinds
    };
    assert_eq!(shape(&columnar_events), shape(&incremental_events));
    assert_eq!(
        shape(&columnar_events),
        ["started", "schema", "chunk", "finished"]
    );
    let totals = |events: &[ProgressEvent]| match events.last() {
        Some(ProgressEvent::Finished {
            total_rows,
            total_bytes,
            ..
        }) => (*total_rows, *total_bytes),
        other => panic!("no terminal event: {other:?}"),
    };
    assert_eq!(totals(&columnar_events), totals(&incremental_events));
}

#[test]
fn a_wide_record_restarts_the_decode_and_the_totals_follow() {
    // The fourth record is wider than the header: Arrow aborts, the schema is
    // widened and the decode starts over.
    let mut text = String::from("a,b\n");
    for i in 0..5 {
        text.push_str(&format!("{i},{i}\n"));
    }
    text.push_str("5,5,5\n");
    let file = csv_file(text);
    let (report, events) = with_events(Profiler::new(), file.path());
    assert_eq!(report.execution.engine.as_deref(), Some("columnar"));
    assert_eq!(report.execution.ragged_row_count, Some(1));
    let Some(ProgressEvent::Finished {
        total_rows,
        total_bytes,
        ..
    }) = events.last()
    else {
        panic!("no terminal event: {events:?}");
    };
    assert_eq!(*total_rows, 6);
    assert_eq!(*total_bytes, len(&file));
    assert_eq!(
        kinds(&events).iter().filter(|k| **k == "started").count(),
        1
    );
}

/// The ragged count under a byte limit covers the rows read, not the file: a
/// wide record forces a pre-scan of the whole file, which the stop then trims.
#[test]
fn a_byte_limit_counts_ragged_rows_among_the_rows_it_read() {
    let mut text = String::from("a,b\n");
    for i in 0..10 {
        text.push_str(&format!("{i}\n")); // short: padded
    }
    text.push_str("x,y,z\n"); // wide, inside the first batch
    for i in 0..40 {
        text.push_str(&format!("{i}\n")); // short, past the stop
    }
    let file = csv_file(text);
    let report = ArrowProfiler::new()
        .csv_config(CsvParserConfig::default())
        .batch_size(12)
        .stop_condition(StopCondition::MaxBytes(10))
        .analyze_csv_file(file.path())
        .unwrap();
    assert_eq!(report.execution.rows_processed, 12);
    assert!(!report.execution.source_exhausted);
    // Ten short rows, the wide one and the first short one after it.
    assert_eq!(report.execution.ragged_row_count, Some(12));
}

/// A CSV of valid UTF-8 text, `pad` bytes of it before one latin-1 byte.
fn csv_with_latin1_after(pad: usize) -> NamedTempFile {
    let mut bytes = b"name,city\n".to_vec();
    while bytes.len() < pad {
        bytes.extend_from_slice(b"ada,rome\n");
    }
    bytes.extend_from_slice(b"Jos\xE9,Malaga\n");
    csv_file(bytes)
}

/// A UTF-8 fault past the 1 MiB window the facade sniffs is the same encoding
/// error as one inside it, on `auto` and on explicit `columnar`, with the byte
/// offset kept in the message.
#[test]
fn a_utf8_fault_past_the_sniff_window_is_an_encoding_error() {
    let early = csv_with_latin1_after(0);
    let late = csv_with_latin1_after((1 << 20) + 4096);
    // The latin-1 byte follows "Jos" in the last 12-byte row.
    let offset = len(&late) - 12 + 3;

    for engine in [EngineType::Auto, EngineType::Columnar] {
        let run = |file: &NamedTempFile| {
            Profiler::new()
                .engine(engine)
                .analyze_file(file.path())
                .expect_err("invalid UTF-8 must not profile")
        };
        let (early_error, late_error) = (run(&early), run(&late));
        assert!(
            matches!(
                early_error,
                dataprof::DataProfilerError::EncodingError { .. }
            ),
            "{engine:?} early: {early_error}"
        );
        match &late_error {
            dataprof::DataProfilerError::EncodingError { detail, guess, .. } => {
                assert!(
                    detail.contains(&format!("offset {offset}")),
                    "{engine:?}: {detail}"
                );
                assert_eq!(guess, "latin-1", "{engine:?}");
            }
            other => panic!("{engine:?} late: expected an encoding error, got {other}"),
        }
    }
}

/// A header and rows of 8 bytes each, so that with a batch of 4095 rows the
/// first batch is exactly four 8 KiB reads of the file.
fn eight_byte_rows(rows: usize) -> NamedTempFile {
    let mut text = String::from("hhhhhhh\n");
    for _ in 0..rows {
        text.push_str("rrrrrrr\n");
    }
    csv_file(text)
}

/// A row cap inside the stop condition bounds the decode on its own, with no
/// CSV config row cap beside it.
#[test]
fn a_row_cap_in_the_stop_condition_bounds_the_columnar_decode() {
    let file = long_csv();
    for condition in [
        StopCondition::MaxRows(7),
        StopCondition::Any(vec![
            StopCondition::MaxRows(7),
            StopCondition::MaxBytes(u64::MAX),
        ]),
    ] {
        let report = ArrowProfiler::new()
            .stop_condition(condition.clone())
            .analyze_csv_file(file.path())
            .unwrap();
        assert_eq!(report.execution.rows_processed, 7, "{condition:?}");
        assert!(!report.execution.source_exhausted, "{condition:?}");
        assert_eq!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxRows(7)),
            "{condition:?}"
        );
    }
}

/// `bytes_consumed` counts every byte the decode pulled from the file, the look
/// past a byte stop included, and the look reads input rather than decoding a
/// second batch: one more 8 KiB buffer here, not another 32 KiB batch.
#[test]
fn a_byte_stop_counts_the_look_past_it_and_decodes_no_second_batch() {
    let file = eight_byte_rows(10_000);
    let report = ArrowProfiler::new()
        .batch_size(4095)
        .stop_condition(StopCondition::MaxBytes(1))
        .analyze_csv_file(file.path())
        .unwrap();
    assert_eq!(report.execution.rows_processed, 4095);
    assert!(!report.execution.source_exhausted);
    // The batch ends on a buffer boundary (four reads of 8192 bytes), and the
    // look past it fills the next buffer.
    assert_eq!(report.execution.bytes_consumed, Some(5 * 8192));
}

/// A byte limit inside a composite reaches the rows the same limit alone
/// reaches: the strict field count is judged on those, not on the capped rows
/// the decode never gets to.
#[test]
fn a_composite_byte_limit_agrees_with_the_byte_limit_alone_under_strict_parsing() {
    let mut text = String::from("a,b\n");
    for i in 0..20_000 {
        text.push_str(&format!("{i},{}\n", i % 7));
    }
    text.push_str("short\n");
    let file = csv_file(text);
    let run = |condition: StopCondition| {
        ArrowProfiler::new()
            .stop_condition(condition)
            .analyze_csv_file(file.path())
            .unwrap()
    };
    let alone = run(StopCondition::MaxBytes(1));
    let composite = run(StopCondition::Any(vec![
        StopCondition::MaxRows(1_000_000),
        StopCondition::MaxBytes(1),
    ]));
    assert_eq!(alone.execution.rows_processed, 8192);
    for report in [&alone, &composite] {
        assert_eq!(report.execution.rows_processed, 8192);
        assert_eq!(
            report.execution.truncation_reason,
            Some(TruncationReason::MaxBytes(1))
        );
    }
    assert_eq!(
        composite.execution.bytes_consumed,
        alone.execution.bytes_consumed
    );
    assert_eq!(
        composite.execution.ragged_row_count,
        alone.execution.ragged_row_count
    );
}

/// 20,000 two-column rows with a three-field record first, which sends the
/// columnar engine through its wide-record repair, and a five-field record at
/// row 18,000, which only a scan that reaches it can see.
fn wide_record_csv() -> NamedTempFile {
    let mut text = String::from("a,b\n1,2,3\n");
    for i in 0..20_000 {
        if i == 18_000 {
            text.push_str("1,2,3,4,5\n");
        }
        text.push_str(&format!("{i},{}\n", i % 7));
    }
    csv_file(text)
}

/// The repair of a byte-limited run reads the prefix the decode reaches, and
/// the same file without a limit still repairs over the whole file.
#[test]
fn a_byte_limited_repair_describes_the_prefix_and_an_unlimited_one_the_file() {
    let file = wide_record_csv();
    let run = |condition: StopCondition| {
        ArrowProfiler::new()
            .csv_config(CsvParserConfig::default())
            .stop_condition(condition)
            .analyze_csv_file(file.path())
            .unwrap()
    };
    let limited = run(StopCondition::MaxBytes(10_000));
    assert_eq!(limited.execution.rows_processed, 8192);
    assert_eq!(limited.column_profiles.len(), 2);
    assert_eq!(limited.execution.ragged_row_count, Some(1));
    let whole = run(StopCondition::Never);
    assert_eq!(whole.execution.rows_processed, 20_002);
    assert_eq!(whole.column_profiles.len(), 2);
    assert_eq!(whole.execution.ragged_row_count, Some(2));
}

/// A decode that restarts after a repair never sends a lower total than one
/// already sent, and `Finished` still equals the report.
#[test]
fn a_repair_restart_never_lowers_the_progress_totals() {
    let mut text = String::from("a,b\n");
    for i in 0..17_000 {
        text.push_str(&format!("{i},{}\n", i % 7));
    }
    text.push_str("1,2,3\n");
    for i in 0..3000 {
        text.push_str(&format!("{i},1\n"));
    }
    let file = csv_file(text);
    let (report, events) = with_events(
        Profiler::new()
            .engine(EngineType::Columnar)
            .csv_flexible(true),
        file.path(),
    );
    let mut last = (0, 0);
    let mut chunks = 0;
    for event in &events {
        if let ProgressEvent::ChunkProcessed {
            rows_processed,
            bytes_consumed,
            ..
        } = event
        {
            assert!(
                *rows_processed >= last.0 && *bytes_consumed >= last.1,
                "{rows_processed}/{bytes_consumed} after {last:?}"
            );
            last = (*rows_processed, *bytes_consumed);
            chunks += 1;
        }
    }
    // Two chunks before the restart, and the restart adds those it passes them.
    assert!(chunks >= 3, "{events:?}");
    let Some(ProgressEvent::Finished {
        total_rows,
        total_bytes,
        ..
    }) = events.last()
    else {
        panic!("no Finished: {events:?}");
    };
    assert_eq!(*total_rows, report.execution.rows_processed);
    assert_eq!(Some(*total_bytes), report.execution.bytes_consumed);
    assert_eq!(report.execution.rows_processed, 20_001);
}

/// Bytes read without a decoded batch to carry them reach `Finished`, not a
/// chunk of their own: a header-only file sends no chunk, and a byte-stopped
/// run sends one per decoded batch.
#[test]
fn bytes_without_a_batch_are_not_a_chunk() {
    let header_only = csv_file("a,b\n");
    let (_, events) = with_events(Profiler::new(), header_only.path());
    assert!(!kinds(&events).contains(&"chunk"), "{events:?}");

    let file = long_csv();
    let (report, events) = with_events(
        Profiler::new().stop_when(StopCondition::MaxBytes(1)),
        file.path(),
    );
    assert_eq!(report.execution.rows_processed, 8192);
    assert_eq!(kinds(&events).iter().filter(|k| **k == "chunk").count(), 1);
    let Some(ProgressEvent::Finished { total_bytes, .. }) = events.last() else {
        panic!("no Finished: {events:?}");
    };
    assert_eq!(Some(*total_bytes), report.execution.bytes_consumed);
}
