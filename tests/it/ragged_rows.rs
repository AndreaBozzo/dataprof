//! Ragged CSV rows must leave a structural-violation signal in the report.
//!
//! Flexible parsing recovers rows whose field count differs from the header
//! (extra fields dropped, missing fields padded to null), but a recovered row
//! is not a clean row. `execution.ragged_row_count` is the honest answer to
//! "did parsing silently go wrong?" — it must be nonzero for broken input and
//! zero for well-formed input. Guards #418 and #462.

use std::io::Write;

use dataprof::Profiler;

fn write_csv(contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    write!(file, "{contents}").unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn ragged_rows_are_counted_not_swallowed() {
    // Row 2 is short (2 fields), row 3 is over-long (4 fields); both differ
    // from the 3-column header and must register as ragged.
    let csv = write_csv("name,age,city\nAlice,25,NYC\nBob,30\nCarol,35,LA,EXTRA\nDave,40,SF\n");

    let report = Profiler::new()
        .analyze_file(csv.path())
        .expect("flexible parsing recovers ragged rows");

    assert_eq!(report.execution.rows_processed, 4);
    assert_eq!(
        report.execution.ragged_row_count,
        Some(2),
        "one short and one over-long row must both count as ragged"
    );
}

#[test]
fn analyze_csv_file_counts_ragged_rows_like_the_engines() {
    // `dataprof::analyze_csv_file` pads and cuts rows the way the engines do,
    // so it must count them the way the engines do (#890).
    let csv = write_csv("name,age,city\nAlice,25,NYC\nBob,30\nCarol,35,LA,EXTRA\nDave,40,SF\n");

    let engines = Profiler::new().analyze_file(csv.path()).unwrap();
    let csv_file =
        dataprof::analyze_csv_file(csv.path(), &dataprof::CsvParserConfig::default()).unwrap();

    assert_eq!(engines.execution.ragged_row_count, Some(2));
    assert_eq!(
        csv_file.execution.ragged_row_count, engines.execution.ragged_row_count,
        "analyze_csv_file must not report ragged rows as clean"
    );
}

#[test]
fn well_formed_csv_reports_zero_ragged_rows() {
    let csv = write_csv("name,age,city\nAlice,25,NYC\nBob,30,LA\n");

    let report = Profiler::new()
        .analyze_file(csv.path())
        .expect("a clean file profiles cleanly");

    assert_eq!(
        report.execution.ragged_row_count,
        Some(0),
        "a file with no field-count violations is not ragged"
    );
}

#[test]
fn truly_broken_example_is_not_reported_clean() {
    // The dogfooding fixture from #418: a 3-column header with a 5-field row.
    // Before the fix this profiled at error_count 0 / consistency 100.
    let report = Profiler::new()
        .analyze_file("examples/test_datasets/truly_broken.csv")
        .expect("flexible parsing recovers the fixture");

    assert!(
        report.execution.ragged_row_count.is_some_and(|n| n > 0),
        "truly_broken.csv must surface a structural-violation signal, got {:?}",
        report.execution.ragged_row_count
    );
}

#[test]
fn strict_file_parsing_keeps_its_own_diagnostic() {
    // Asking for strict parsing opts out of recovery, so the auto engine must
    // not retry under a second parser and replace the actionable CSV error
    // with "all engines failed".
    let csv = write_csv("name,age,city\nAlice,25,NYC\nBob,30\n");

    let err = Profiler::new()
        .csv_flexible(false)
        .analyze_file(csv.path())
        .expect_err("strict parsing must reject a ragged record");

    let message = err.to_string();
    assert!(
        !message.contains("All engines failed"),
        "a deterministic parse rejection must not be buried: {message}"
    );
    assert!(message.contains("3 fields"), "unexpected error: {message}");
}

#[test]
fn csv_engines_count_no_ragged_row_past_the_cap() {
    use dataprof::{EngineType, StopCondition};

    let cases = [
        (
            "ragged rows only past the cap",
            1u64,
            "name,age,city\nAlice,25,Rome\nBob,30\nCarl,40,Milan,x\n",
            0usize,
        ),
        (
            "ragged rows on both sides of the cap",
            2,
            "name,age,city\nAlice,25\nBob,30,Rome\nCarl,40\nDan,50,Turin,x\n",
            1,
        ),
        (
            "cap of zero",
            0,
            "name,age,city\nAlice,25\nBob,30,Rome\n",
            0,
        ),
        (
            "cap the file never reaches",
            10,
            "name,age,city\nAlice,25\nBob,30,Rome\nCarl,40,Milan,x\n",
            2,
        ),
    ];

    let mut wrong = Vec::new();
    for (case, cap, data, expected) in cases {
        let csv = write_csv(data);
        for engine in [EngineType::Incremental, EngineType::Columnar] {
            let report = Profiler::new()
                .engine(engine)
                .stop_when(StopCondition::MaxRows(cap))
                .analyze_file(csv.path())
                .unwrap();
            let count = report.execution.ragged_row_count;
            if count != Some(expected) {
                wrong.push(format!(
                    "{engine:?}, {case}: {count:?}, expected Some({expected})"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
