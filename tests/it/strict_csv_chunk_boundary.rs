//! Strict CSV parsing refuses a record whose field count differs from the
//! header's wherever a chunk boundary falls (#1202). The `csv` crate's strict
//! mode compares a record only with the previous record it read, so a reader
//! that restarted it per chunk profiled a ragged record that started a chunk.
//! The columnar engine reads one batch at a time and has to refuse the same
//! records. Flexible parsing still recovers and counts every ragged row.
//!
//! `python/tests/test_strict_csv_chunk_boundary.py` is the Python twin.

use std::io::Write;

use dataprof::Profiler;

/// `(case, source, ragged rows)`: each source holds ragged records.
fn sources() -> Vec<(&'static str, String, usize)> {
    let mut one_width_run = String::from("name,age,city\n");
    for index in 0..40 {
        one_width_run.push_str(&format!("person{index},{index},Rome\n"));
    }
    // A run of records that all share one wrong width: a chunk that starts at
    // the first of them holds nothing the previous-record rule can refuse.
    for index in 0..40 {
        one_width_run.push_str(&format!("person{index},{index}\n"));
    }
    vec![
        (
            "short record",
            "name,age,city\nAlice,25,Rome\nBob,30\nCarl,40,Milan\n".to_string(),
            1,
        ),
        (
            "long record",
            "name,age,city\nAlice,25,Rome\nBob,30,Milan,extra\nCarl,40,Milan\n".to_string(),
            1,
        ),
        (
            "ragged last record",
            "name,age,city\nAlice,25,Rome\nBob,30,Milan\nCarl,40\n".to_string(),
            1,
        ),
        ("run of one wrong width", one_width_run, 40),
    ]
}

fn write_csv(contents: &str) -> tempfile::NamedTempFile {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    write!(file, "{contents}").unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn strict_parsing_refuses_a_ragged_record() {
    let mut wrong = Vec::new();
    for (case, source, _) in sources() {
        let csv = write_csv(&source);
        match Profiler::new().csv_flexible(false).analyze_file(csv.path()) {
            Ok(report) => wrong.push(format!(
                "{case}: profiled {} rows, {:?} ragged",
                report.execution.rows_processed, report.execution.ragged_row_count
            )),
            Err(error) if !error.to_string().contains("fields") => {
                wrong.push(format!("{case}: {error}"))
            }
            Err(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn flexible_parsing_counts_every_ragged_record() {
    let mut wrong = Vec::new();
    for (case, source, ragged) in sources() {
        let csv = write_csv(&source);
        let rows = source.lines().count() - 1;
        let outcome = Profiler::new().csv_flexible(true).analyze_file(csv.path());
        match outcome {
            Ok(report)
                if report.execution.rows_processed == rows
                    && report.execution.ragged_row_count == Some(ragged) => {}
            Ok(report) => wrong.push(format!(
                "{case}: rows {}, ragged {:?}",
                report.execution.rows_processed, report.execution.ragged_row_count
            )),
            Err(error) => wrong.push(format!("{case}: {error}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
