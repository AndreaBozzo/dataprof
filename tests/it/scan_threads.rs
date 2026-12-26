//! Columnar input is profiled on several threads (#1672).
//!
//! The thread count may change how long a scan takes and nothing in its
//! report. Each source here is larger than one batch of the CSV engine
//! (8,192 rows), so batches are profiled on several threads and a CSV decodes
//! the next batch meanwhile. `python/tests/test_scan_threads.py` is the Python
//! twin.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dataprof::{
    DataProfilerError, FileFormat, MetricPack, ProfileReport, Profiler, ProgressEvent,
    StopCondition,
};
use tempfile::NamedTempFile;

const ROWS: usize = 20_000;

/// Nulls, repeated rows, ambiguous slash dates that settle only late, a column
/// that turns from numbers to text in the second batch, and a high-cardinality
/// column that fills its reservoir.
fn row(index: usize) -> String {
    let id = index % (ROWS - 50);
    let amount = match id % 11 {
        0 => String::new(),
        1 => "NA".to_string(),
        _ => format!("{}.{:02}", id % 997, id % 100),
    };
    let day = if id > 15_000 {
        1 + id % 28
    } else {
        1 + id % 12
    };
    format!(
        "{id},{amount},{day:02}/{:02}/2024,2024-{:02}-{:02}T10:00:00,{},{},user{id}@example.com",
        1 + id % 12,
        1 + id % 12,
        1 + id % 28,
        if id < 9_000 {
            id.to_string()
        } else {
            format!("late-{id}")
        },
        ["north", "south", "", "east"][id % 4],
    )
}

fn csv(rows: impl Iterator<Item = String>) -> String {
    let mut text = String::from("id,amount,slash,stamp,mixed,area,email\n");
    for row in rows {
        writeln!(text, "{row}").unwrap();
    }
    text
}

fn file(suffix: &str, contents: &[u8]) -> NamedTempFile {
    let mut file = NamedTempFile::with_suffix(suffix).unwrap();
    file.write_all(contents).unwrap();
    file.flush().unwrap();
    file
}

/// Every key of the report but those that differ between two runs of the same
/// scan.
fn stable(report: &ProfileReport) -> serde_json::Value {
    let mut document = serde_json::to_value(report).unwrap();
    let root = document.as_object_mut().unwrap();
    root.remove("id").expect("a report has an id");
    root.remove("timestamp").expect("a report has a timestamp");
    let execution = root["execution"].as_object_mut().unwrap();
    execution.remove("scan_time_ms");
    execution.remove("throughput_rows_sec");
    execution.remove("memory_peak_mb");
    document
}

/// The report or the error, and the progress, of one scan.
#[derive(Debug, PartialEq)]
struct Outcome {
    result: Result<serde_json::Value, String>,
    progress: Vec<(usize, u64)>,
}

fn outcome(profiler: Profiler, threads: usize, analyze: Analyze) -> Outcome {
    let progress = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&progress);
    let profiler = profiler
        .threads(threads)
        .progress_interval(Duration::ZERO)
        .on_progress(move |event| {
            if let ProgressEvent::ChunkProcessed {
                rows_processed,
                bytes_consumed,
                ..
            } = event
            {
                seen.lock().unwrap().push((rows_processed, bytes_consumed));
            }
        });
    let result = analyze(&profiler)
        .map(|report| stable(&report))
        .map_err(|error| error.to_string());
    let progress = progress.lock().unwrap().clone();
    Outcome { result, progress }
}

fn names(columns: &[&str]) -> Vec<String> {
    columns.iter().map(ToString::to_string).collect()
}

type Configure = fn(Profiler) -> Profiler;

const OPTIONS: [(&str, Configure); 7] = [
    ("default", |p| p),
    ("schema only", |p| p.metric_packs(vec![MetricPack::Schema])),
    ("a row cap", |p| p.stop_when(StopCondition::MaxRows(9_000))),
    ("a byte stop", |p| {
        p.stop_when(StopCondition::MaxBytes(300_000))
    }),
    ("a small memory budget", |p| p.memory_limit_mb(1)),
    ("selected columns", |p| {
        p.columns(names(&["mixed", "slash"]))
    }),
    ("groups, keys, counts and dates", |p| {
        p.group_by("area")
            .unique_keys(vec![names(&["id", "area"]), names(&["area", "slash"])])
            .value_counts(BTreeMap::from([("area".to_string(), 8)]))
            .unique_count_exact_limits(BTreeMap::from([("email".to_string(), 50_000)]))
            .temporal_columns(names(&["slash", "stamp"]))
    }),
];

type Analyze<'a> = &'a dyn Fn(&Profiler) -> Result<ProfileReport, DataProfilerError>;

/// Scan with 1, 2 and 8 threads and compare the outcomes.
fn compare(source: &str, option: &str, configure: Configure, analyze: Analyze, succeeds: bool) {
    let one = outcome(configure(Profiler::new()), 1, analyze);
    assert_eq!(
        one.result.is_ok(),
        succeeds,
        "[{source}, {option}] {:?}",
        one.result
    );
    for threads in [2, 8] {
        assert!(
            outcome(configure(Profiler::new()), threads, analyze) == one,
            "[{source}, {option}] {threads} threads changed the outcome"
        );
    }
}

fn compare_options(source: &str, analyze: Analyze) {
    for (option, configure) in OPTIONS {
        compare(source, option, configure, analyze, true);
    }
}

#[test]
fn a_csv_reads_the_same_on_any_number_of_threads() {
    let text = csv((0..ROWS).map(row));
    let source = file(".csv", text.as_bytes());
    compare_options("CSV file", &|p| p.analyze_file(source.path()));
    compare_options("CSV bytes", &|p| {
        p.analyze_bytes(text.clone(), FileFormat::Csv, "orders")
    });
}

/// Short and wide rows, the wide ones restarting the scan from the first row.
/// The cap of 9,000 rows ends before the ones further down.
#[test]
fn a_ragged_csv_reads_the_same_on_any_number_of_threads() {
    let short = csv((0..ROWS).map(|i| match i {
        500 | 10_000 | 17_000 => format!("{i},1"),
        _ => row(i),
    }));
    let short = file(".csv", short.as_bytes());
    compare_options("short rows", &|p| p.analyze_file(short.path()));

    let wide = csv((0..ROWS).map(|i| match i {
        8_500 | 12_000 => format!("{},surplus", row(i)),
        _ => row(i),
    }));
    let wide = file(".csv", wide.as_bytes());
    compare_options("wide rows", &|p| p.analyze_file(wide.path()));
}

/// A batch that cannot be decoded fails the scan with the same error, and is
/// never reached by a scan that stops before it.
#[test]
fn an_undecodable_csv_fails_the_same_on_any_number_of_threads() {
    let mut text = csv((0..18_000).map(row)).into_bytes();
    text.extend_from_slice(b"1,\xff\xfe,01/01/2024,x,y,z,w\n");
    let source = file(".csv", &text);
    let analyze: Analyze = &|p| p.analyze_file(source.path());
    compare("undecodable", "default", |p| p, analyze, false);
    let capped: Configure = |p| p.stop_when(StopCondition::MaxRows(5_000));
    compare("undecodable", "a row cap", capped, analyze, true);
}

#[cfg(feature = "parquet")]
#[test]
fn typed_columns_read_the_same_on_any_number_of_threads() {
    use arrow::array::{
        ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, ListArray,
        StringArray,
    };
    use arrow::datatypes::Int64Type;
    use arrow::record_batch::RecordBatch;

    let kept = |i: usize| !i.is_multiple_of(13);
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from_iter_values(0..ROWS as i64))),
        (
            "amount",
            Arc::new(Float64Array::from_iter(
                (0..ROWS).map(|i| kept(i).then_some(i as f64 / 7.0)),
            )),
        ),
        (
            "price",
            Arc::new(
                Decimal128Array::from_iter((0..ROWS).map(|i| kept(i).then_some(i as i128)))
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
        ),
        (
            "slash",
            Arc::new(Date32Array::from_iter_values(
                (0..ROWS).map(|i| 19_000 + (i % 900) as i32),
            )),
        ),
        (
            "stamp",
            Arc::new(Date32Array::from_iter(
                (0..ROWS).map(|i| kept(i).then_some(20_000 - (i % 400) as i32)),
            )),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter((0..ROWS).map(|i| Some(i % 3 == 0)))),
        ),
        (
            "mixed",
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("value-{i}")),
            )),
        ),
        (
            "area",
            Arc::new(StringArray::from_iter(
                (0..ROWS).map(|i| kept(i).then_some(["north", "south", "east"][i % 3])),
            )),
        ),
        (
            "email",
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("user{i}@example.com")),
            )),
        ),
        (
            "tags",
            Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(
                (0..ROWS).map(|i| Some(vec![Some(i as i64), None])),
            )),
        ),
    ];
    // A list has no canonical cell, so the whole set has no row fingerprint and
    // the set without the list does.
    let without_list = columns[..columns.len() - 1].to_vec();
    for (columns, fingerprinted) in [(columns, false), (without_list, true)] {
        compare_batch(RecordBatch::try_from_iter(columns).unwrap(), fingerprinted);
    }
}

#[cfg(feature = "parquet")]
fn compare_batch(batch: arrow::record_batch::RecordBatch, fingerprinted: bool) {
    let parquet = NamedTempFile::with_suffix(".parquet").unwrap();
    let mut writer =
        parquet::arrow::ArrowWriter::try_new(parquet.reopen().unwrap(), batch.schema(), None)
            .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let report = Profiler::new().analyze_file(parquet.path()).unwrap();
    assert_eq!(
        stable(&report)
            .get("row_fingerprint")
            .is_some_and(|f| !f.is_null()),
        fingerprinted
    );
    // A byte stop does not apply to batches.
    for (option, configure) in OPTIONS.into_iter().filter(|(o, _)| *o != "a byte stop") {
        let file: Analyze = &|p| p.analyze_file(parquet.path());
        compare("Parquet", option, configure, file, true);
        let batches: Analyze = &|p| {
            let slices = [batch.slice(0, 12_000), batch.slice(12_000, ROWS - 12_000)];
            p.analyze_batches(
                batch.schema(),
                slices.into_iter().map(Ok::<_, DataProfilerError>),
                "orders",
            )
        };
        // Batches already in memory refuse a memory budget.
        if option != "a small memory budget" {
            compare("batches", option, configure, batches, true);
        }
    }
}

#[test]
fn a_scan_needs_at_least_one_thread() {
    let profiler = Profiler::new().threads(0);
    let sources: [(&str, &'static [u8], _); 2] = [
        ("CSV", b"a\n1\n", FileFormat::Csv),
        ("JSON", br#"[{"a":1}]"#, FileFormat::Json),
    ];
    for (label, data, format) in sources {
        let error = profiler
            .analyze_bytes(data, format, "a")
            .expect_err(label)
            .to_string();
        assert!(
            error.contains("threads must be at least 1"),
            "[{label}] {error}"
        );
    }
}
