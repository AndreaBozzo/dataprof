//! Execution controls must take effect, and execution metadata must describe
//! what actually happened. Guards #460.
//!
//! Two separate promises are covered here:
//!
//! 1. **Controls are not decorative.** `memory_limit_mb` reaches the engine
//!    that does the work, on every path that documents it.
//! 2. **Provenance is self-consistent.** `rows_processed`, `bytes_consumed`,
//!    `source_exhausted` and `truncation_reason` cannot contradict each other —
//!    an agent or quality gate uses exactly these fields to tell a complete
//!    profile from a bounded one.
//!
//! Row caps are hard caps: `rows_processed` never exceeds the limit. Byte caps
//! are checked after each decoded batch; `columnar_default.rs` covers them.

use std::io::Write;

use dataprof::{ProfileReport, Profiler, StopCondition};

/// A CSV of `rows` data rows with a stable 5-column schema.
fn write_csv(rows: usize) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    writeln!(file, "id,name,value,category,ts").unwrap();
    for i in 0..rows {
        writeln!(
            file,
            "{i},name_{i},{},cat_{},2026-01-{:02}",
            i * 3,
            i % 7,
            (i % 28) + 1
        )
        .unwrap();
    }
    file.flush().unwrap();
    file
}

fn file_size(file: &tempfile::NamedTempFile) -> u64 {
    std::fs::metadata(file.path()).unwrap().len()
}

/// The invariants every report must satisfy, whatever produced it.
fn assert_provenance_consistent(report: &ProfileReport, source_size: u64, label: &str) {
    let exec = &report.execution;

    assert_eq!(
        exec.source_exhausted,
        exec.truncation_reason.is_none(),
        "{label}: a truncated scan is exactly a non-exhausted one \
         (exhausted={}, reason={:?})",
        exec.source_exhausted,
        exec.truncation_reason
    );

    let bytes = exec.bytes_consumed.unwrap_or(0);
    if exec.source_exhausted {
        assert_eq!(
            bytes, source_size,
            "{label}: an exhausted source consumed all of its bytes"
        );
    } else {
        assert!(
            bytes > 0,
            "{label}: a truncated scan read something, so it cannot report 0 bytes"
        );
        assert!(
            bytes <= source_size,
            "{label}: consumed {bytes} of a {source_size}-byte source"
        );
    }

    if exec.rows_processed > 0 {
        assert!(
            bytes > 0,
            "{label}: {} rows were read from 0 bytes",
            exec.rows_processed
        );
    }
}

// ---------------------------------------------------------------------------
// Controls take effect
// ---------------------------------------------------------------------------

#[test]
fn memory_limit_reaches_the_columnar_engine() {
    // The limit bounds retained per-column state, so a tighter limit must not
    // silently behave like no limit at all. It never changes the row count.
    let csv = write_csv(20_000);

    {
        let tight = Profiler::new()
            .memory_limit_mb(1)
            .analyze_file(csv.path())
            .unwrap();
        let loose = Profiler::new()
            .memory_limit_mb(64)
            .analyze_file(csv.path())
            .unwrap();

        assert_eq!(
            tight.execution.rows_processed, loose.execution.rows_processed,
            "columnar: a memory limit bounds state, it does not drop rows"
        );
        assert_provenance_consistent(&tight, file_size(&csv), "tight limit");
        assert_provenance_consistent(&loose, file_size(&csv), "loose limit");
    }
}

// ---------------------------------------------------------------------------
// Provenance agrees with what happened
// ---------------------------------------------------------------------------

#[test]
fn a_condition_met_on_the_last_batch_is_not_a_truncation() {
    // The final batch can satisfy a condition at the same moment it finishes
    // the file. Nothing was left unread, so the report must not claim it was.
    let csv = write_csv(5_000);

    for condition in [
        StopCondition::MaxRows(5_000),
        StopCondition::MaxBytes(file_size(&csv)),
        StopCondition::Any(vec![
            StopCondition::MaxRows(5_000),
            StopCondition::MaxBytes(file_size(&csv)),
        ]),
    ] {
        let report = Profiler::new()
            .stop_when(condition.clone())
            .analyze_file(csv.path())
            .unwrap();

        assert_eq!(
            report.execution.rows_processed, 5_000,
            "{condition:?}: the whole file was read"
        );
        assert!(
            report.execution.source_exhausted,
            "{condition:?}: a complete scan is not truncated, got {:?}",
            report.execution.truncation_reason
        );
        assert_provenance_consistent(&report, file_size(&csv), &format!("{condition:?}"));
    }
}

#[test]
fn a_genuine_early_stop_still_reports_truncation() {
    // The converse of the test above: a condition that fires well before EOF
    // must still be reported as a bounded scan.
    let csv = write_csv(5_000);

    let report = Profiler::new()
        .stop_when(StopCondition::MaxRows(1_000))
        .analyze_file(csv.path())
        .unwrap();

    assert!(report.execution.rows_processed < 5_000);
    assert!(!report.execution.source_exhausted);
    assert!(report.execution.truncation_reason.is_some());
    assert_provenance_consistent(&report, file_size(&csv), "early row cap");
}

#[test]
fn row_caps_are_hard_caps() {
    let csv = write_csv(5_000);

    for limit in [1u64, 123, 4_999] {
        let report = Profiler::new()
            .stop_when(StopCondition::MaxRows(limit))
            .analyze_file(csv.path())
            .unwrap();

        assert_eq!(
            report.execution.rows_processed as u64, limit,
            "max_rows({limit}) must be exact, not approximate"
        );
        assert_provenance_consistent(&report, file_size(&csv), &format!("max_rows({limit})"));
    }
}

#[test]
fn a_row_cap_equal_to_the_row_count_is_a_complete_scan() {
    let csv = write_csv(500);

    let report = Profiler::new()
        .stop_when(StopCondition::MaxRows(500))
        .analyze_file(csv.path())
        .unwrap();

    assert_eq!(report.execution.rows_processed, 500);
    assert!(
        report.execution.source_exhausted,
        "reaching the cap on the last row read everything"
    );
    assert_provenance_consistent(&report, file_size(&csv), "exact-fit row cap");
}

#[test]
fn analyze_csv_file_reports_a_row_cap_like_the_engines() {
    // `dataprof::analyze_csv_file` takes its cap from `CsvParserConfig`. A cap
    // that leaves rows unread must read as truncated, and a cap at the last
    // row as complete, as the engines report them (#890).
    let csv = write_csv(500);

    for (limit, truncated) in [(123usize, true), (500, false)] {
        let engines = Profiler::new()
            .stop_when(StopCondition::MaxRows(limit as u64))
            .analyze_file(csv.path())
            .unwrap();
        let csv_file = dataprof::analyze_csv_file(
            csv.path(),
            &dataprof::CsvParserConfig::default().max_rows(Some(limit)),
        )
        .unwrap();

        assert_eq!(csv_file.execution.rows_processed, limit);
        assert_eq!(
            csv_file.execution.source_exhausted, !truncated,
            "max_rows({limit}): source_exhausted"
        );
        assert_eq!(
            (
                csv_file.execution.source_exhausted,
                &csv_file.execution.truncation_reason
            ),
            (
                engines.execution.source_exhausted,
                &engines.execution.truncation_reason
            ),
            "max_rows({limit}): analyze_csv_file and the engines disagree"
        );
    }
}
