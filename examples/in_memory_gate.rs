//! Gate data that never becomes a file: text from a reader, and Arrow batches.
//!
//! Run with `cargo run --example in_memory_gate`.

use std::sync::Arc;

use anyhow::{Result, ensure};
use dataprof::arrow::array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
};
use dataprof::arrow::error::ArrowError;
use dataprof::{FileFormat, ProfileReport, Profiler, QualityPolicy, StopCondition, Verdict};

/// Order ids, with `None` where the producer lost one.
type Drop = [Option<i64>; 4];

const CLEAN: Drop = [Some(1), Some(2), Some(3), Some(4)];
const LOST_AN_ID: Drop = [Some(1), Some(2), None, Some(4)];

/// Any `std::io::Read` will do: a socket, a decompressor, a subprocess.
fn from_reader(profiler: &Profiler, drop: &Drop) -> Result<ProfileReport> {
    let mut csv = String::from("order_id,city\n");
    for id in drop {
        csv += &format!("{},Rome\n", id.map(|id| id.to_string()).unwrap_or_default());
    }
    Ok(profiler.analyze_reader(csv.as_bytes(), FileFormat::Csv, "orders")?)
}

/// A Parquet, Flight or ADBC reader implements the same `RecordBatchReader`.
fn from_batches(profiler: &Profiler, drop: &Drop) -> Result<ProfileReport> {
    let batches = drop
        .chunks(2)
        .map(|ids| {
            let ids: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
            let cities: ArrayRef = Arc::new(StringArray::from(vec!["Rome"; 2]));
            RecordBatch::try_from_iter([("order_id", ids), ("city", cities)])
        })
        .collect::<Vec<_>>();
    let schema = batches[0].as_ref().expect("a valid batch").schema();
    let reader = RecordBatchIterator::new(batches, schema);
    Ok(profiler.analyze_batches(reader.schema(), reader, "orders")?)
}

fn main() -> Result<()> {
    let policy = QualityPolicy::new()
        .min_rows(1)
        .max_null_count("order_id", 0);
    let whole = Profiler::new();
    let capped = Profiler::new().stop_when(StopCondition::MaxRows(2));

    for (route, profile) in [
        (
            "reader",
            from_reader as fn(&Profiler, &Drop) -> Result<ProfileReport>,
        ),
        ("batches", from_batches),
    ] {
        for (label, profiler, drop, expected) in [
            ("clean drop", &whole, &CLEAN, Verdict::Pass),
            ("lost order id", &whole, &LOST_AN_ID, Verdict::Fail),
            // Two clean rows say nothing about the rows behind the cap.
            (
                "same drop, capped",
                &capped,
                &LOST_AN_ID,
                Verdict::Inconclusive,
            ),
        ] {
            let report = profile(profiler, drop)?;
            let verdict = policy.evaluate(&report)?.verdict;
            println!(
                "{route:<8} {label:<18} {} rows: {verdict}",
                report.execution.rows_processed
            );
            ensure!(verdict == expected, "{route}, {label}: got {verdict}");
        }
    }

    // A batch that fails is an error, so there is no report to judge.
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let batch = RecordBatch::try_from_iter([("order_id", ids)])?;
    let schema = batch.schema();
    let broken = [
        Ok(batch),
        Err(ArrowError::IpcError("connection reset".into())),
    ];
    let error = whole
        .analyze_batches(schema, broken, "orders")
        .expect_err("the second batch failed");
    println!("batches  producer failed    no report: {error}");
    Ok(())
}
