//! A null vocabulary that keeps blank CSV fields as values runs on the columnar
//! engine, with the report the incremental engine wrote for it (#1567).
//!
//! `NullValues::replace` and per-column lists drop the blank marker, so an empty
//! field stays a value. Only the incremental engine applied that, and `auto`
//! sent such a request to it. The expected numbers below were captured from the
//! incremental engine before it was removed.

use std::io::Write;

use dataprof::{CsvParserConfig, NullValues, ProfileReport, Profiler};
use dataprof_engines::columnar::ArrowProfiler;
use tempfile::NamedTempFile;

fn csv_file(text: &str) -> NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(text.as_bytes()).unwrap();
    file.flush().unwrap();
    file
}

/// Expected columns as (name, data type, null count, total count, unique count).
type Column = (&'static str, &'static str, usize, usize, Option<usize>);

struct Case {
    label: &'static str,
    text: &'static str,
    values: fn() -> NullValues,
    columns: &'static [Column],
    rows: usize,
    ragged: usize,
}

fn replace_na() -> NullValues {
    NullValues::replace(["NA"])
}

fn b_only() -> NullValues {
    NullValues::from_columns([
        ("*", NullValues::add(["NA"])),
        ("b", NullValues::replace(["NA"])),
    ])
}

const CASES: [Case; 7] = [
    Case {
        label: "blanks stay values",
        text: "a,b,c\n1,,x\n2,y,\n,NA,z\n4,w,x\n5,,\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 5, Some(5)),
            ("b", "String", 1, 5, Some(3)),
            ("c", "String", 0, 5, Some(3)),
        ],
        rows: 5,
        ragged: 0,
    },
    Case {
        label: "quoted empty and bare empty",
        text: "a,b\n1,\"\"\n2,\"x,y\"\n,\"\"\n3,\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 4, Some(4)),
            ("b", "String", 0, 4, Some(2)),
        ],
        rows: 4,
        ragged: 0,
    },
    Case {
        label: "short and long rows",
        text: "a,b,c\n1,,x\n2\n3,y\n,,\n4,5,6,7\n8\n,\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 7, Some(6)),
            ("b", "String", 2, 7, Some(3)),
            ("c", "String", 4, 7, Some(3)),
        ],
        rows: 7,
        ragged: 5,
    },
    Case {
        label: "rows wider than the header",
        text: "a,b\n1,\n2,3,4,5\n,\n6\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 4, Some(4)),
            ("b", "String", 1, 4, Some(2)),
        ],
        rows: 4,
        ragged: 2,
    },
    Case {
        label: "duplicate short rows",
        text: "a,b\n1,\n1,\n2\n2\n,\n,\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 6, Some(3)),
            ("b", "String", 2, 6, Some(1)),
        ],
        rows: 6,
        ragged: 2,
    },
    Case {
        label: "line ends and blank lines",
        text: "a,b\r\n1,\r\n\r\n2,x\r\n,\r\n",
        values: replace_na,
        columns: &[
            ("a", "String", 0, 3, Some(3)),
            ("b", "String", 0, 3, Some(2)),
        ],
        rows: 3,
        ragged: 0,
    },
    Case {
        label: "a list for one column",
        text: "a,b,c\n1,,x\n2,y,\n,NA,z\n4,w,x\n5,,\n",
        values: b_only,
        columns: &[
            ("a", "Integer", 1, 5, Some(4)),
            ("b", "String", 1, 5, Some(3)),
            ("c", "String", 2, 5, Some(2)),
        ],
        rows: 5,
        ragged: 0,
    },
];

type Shape = (String, &'static str, usize, usize, Option<usize>);

fn owned(columns: &[Column]) -> Vec<Shape> {
    columns
        .iter()
        .map(|&(name, kind, nulls, total, unique)| (name.to_string(), kind, nulls, total, unique))
        .collect()
}

fn shape(report: &ProfileReport) -> Vec<Shape> {
    report
        .column_profiles
        .iter()
        .map(|column| {
            (
                column.name.clone(),
                match column.data_type {
                    dataprof::DataType::String => "String",
                    dataprof::DataType::Integer => "Integer",
                    ref other => panic!("unexpected type {other:?}"),
                },
                column.null_count,
                column.total_count,
                column.unique_count,
            )
        })
        .collect()
}

#[test]
fn blank_field_vocabularies_report_what_the_incremental_engine_reported() {
    let mut wrong = Vec::new();
    for case in &CASES {
        let file = csv_file(case.text);
        let report = Profiler::new()
            .null_values((case.values)())
            .analyze_file(file.path())
            .unwrap();
        if report.execution.engine.as_deref() != Some("columnar") {
            wrong.push(format!(
                "{}: ran on {:?}",
                case.label, report.execution.engine
            ));
        }
        if shape(&report) != owned(case.columns) {
            wrong.push(format!(
                "{}: columns {:?}, expected {:?}",
                case.label,
                shape(&report),
                case.columns
            ));
        }
        if report.execution.rows_processed != case.rows
            || report.execution.ragged_row_count != Some(case.ragged)
        {
            wrong.push(format!(
                "{}: {} rows and {:?} ragged, expected {} and {}",
                case.label,
                report.execution.rows_processed,
                report.execution.ragged_row_count,
                case.rows,
                case.ragged
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_row_cap_still_counts_only_the_rows_it_reads() {
    let file = csv_file("a,b,c\n1,,x\n2,y,\n,NA,z\n4,w,x\n5,,\n");
    let report = Profiler::new()
        .null_values(replace_na())
        .stop_when(dataprof::StopCondition::MaxRows(3))
        .analyze_file(file.path())
        .unwrap();
    assert_eq!(report.execution.rows_processed, 3);
    assert!(!report.execution.source_exhausted);
    let counts: Vec<(usize, usize, Option<usize>)> = report
        .column_profiles
        .iter()
        .map(|c| (c.null_count, c.total_count, c.unique_count))
        .collect();
    assert_eq!(counts, [(0, 3, Some(3)), (1, 3, Some(2)), (0, 3, Some(3))]);
}

#[test]
fn a_strict_read_still_refuses_a_short_row_under_a_blank_vocabulary() {
    let file = csv_file("a,b,c\n1,,x\n2\n");
    let error = Profiler::new()
        .null_values(replace_na())
        .csv_flexible(false)
        .analyze_file(file.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("record 2"), "{error}");
}

/// `trim_whitespace` is a field of the engine-internal `CsvParserConfig`; no
/// `Profiler` or Python option sets it. The columnar engine does not trim, so
/// it says so instead of reporting untrimmed values.
#[test]
fn the_columnar_engine_refuses_trim_whitespace() {
    let file = csv_file("a,b\n 1 ,x\n");
    let config = CsvParserConfig {
        trim_whitespace: true,
        ..CsvParserConfig::default()
    };
    let error = ArrowProfiler::new()
        .csv_config(config)
        .analyze_csv_file(file.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("trim whitespace"), "{error}");
}
