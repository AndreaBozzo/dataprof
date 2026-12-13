//! Logical record counts and stopping fractions. Python twin: test_row_estimation.py.

use dataprof::{ChunkSize, EngineType, MetricPack, Profiler, StopCondition};
use std::io::Write;

fn fixtures() -> Vec<(&'static str, Vec<u8>, u64)> {
    let mut growing = String::from("a,b\n");
    for i in 0..200_000 {
        growing.push_str(&format!("{i},{}\n", i * 2));
    }
    let mut quoted = String::from("id,note\n");
    for i in 0..30_000 {
        quoted.push_str(&format!("{i},\"{}\nline two {i}\"\n", "x".repeat(400)));
    }
    let short = format!("value\n{}", "123456789\n".repeat(20_000));
    let wide = format!("value\n{}", format!("{}\n", "7".repeat(100)).repeat(20_000));
    vec![
        ("growing", growing.into_bytes(), 200_000),
        ("quoted", quoted.into_bytes(), 30_000),
        ("short", short.into_bytes(), 20_000),
        ("wide", wide.into_bytes(), 20_000),
    ]
}

fn file(bytes: &[u8]) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::with_suffix(".csv").unwrap();
    file.write_all(bytes).unwrap();
    file.flush().unwrap();
    file
}

#[test]
fn schema_pack_counts_logical_records_exactly() {
    let mut wrong = Vec::new();
    for (case, bytes, expected) in fixtures() {
        let file = file(&bytes);
        let report = Profiler::new()
            .metric_packs(vec![MetricPack::Schema])
            .analyze_file(file.path())
            .unwrap();
        let rows = report.execution.rows_processed as u64;
        if rows != expected || !report.execution.source_exhausted {
            wrong.push(format!("{case}: {rows}, expected exact {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn incremental_confidence_means_fraction_of_logical_records() {
    let mut wrong = Vec::new();
    for (case, bytes, total) in fixtures() {
        let file = file(&bytes);
        let report = Profiler::new()
            .engine(EngineType::Incremental)
            .chunk_size(ChunkSize::Fixed(4096))
            .stop_when(StopCondition::ConfidenceThreshold(0.5))
            .analyze_file(file.path())
            .unwrap();
        let rows = report.execution.rows_processed as u64;
        // At most one parsed chunk crosses the fraction. The shortest row is 4 bytes.
        if rows < total / 2 || rows > total / 2 + 1024 {
            wrong.push(format!(
                "{case}: {rows}, expected {}..={}",
                total / 2,
                total / 2 + 1024
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
