//! Gate a SQLite extract before publishing it, then check its CSV export.
//!
//! Run with `cargo run --example database_checkpoint --features sqlite`.

use std::path::Path;

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use dataprof::{
    CheckCode, DatabaseConfig, FindingCode, MetricValue, ProfileReport, Profiler, QualityPolicy,
    Verdict,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

const QUERY: &str =
    "SELECT order_number, received_at FROM orders WHERE batch = 'today' ORDER BY rowid";

fn profiler() -> Profiler {
    Profiler::new()
        .temporal_columns(vec!["received_at".to_owned()])
        .identifier_columns(vec!["order_number".to_owned()])
        .reference_date(NaiveDate::from_ymd_opt(2026, 1, 21).expect("valid reference date"))
}

async fn create_batch(db: &Path) -> Result<sqlx::SqlitePool> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(db)
                .create_if_missing(true),
        )
        .await?;
    sqlx::query("CREATE TABLE orders (batch TEXT, order_number TEXT, received_at TEXT)")
        .execute(&pool)
        .await?;

    // Two rows share an order number but differ in their receipt times.
    for (batch, order, received) in [
        ("today", "00123", "20/01/2026 07:30"),
        ("today", "00456", "21/01/2026 07:30"),
        ("today", "00456", "21/01/2026 08:15"),
        ("yesterday", "00789", "20/01/2026 07:30"),
    ] {
        sqlx::query("INSERT INTO orders VALUES (?, ?, ?)")
            .bind(batch)
            .bind(order)
            .bind(received)
            .execute(&pool)
            .await?;
    }
    Ok(pool)
}

async fn export_batch(pool: &sqlx::SqlitePool, csv_path: &Path) -> Result<()> {
    let mut csv = csv::Writer::from_path(csv_path)?;
    csv.write_record(["order_number", "received_at"])?;
    for row in sqlx::query_as::<_, (String, String)>(QUERY)
        .fetch_all(pool)
        .await?
    {
        csv.serialize(row)?;
    }
    csv.flush()?;
    Ok(())
}

#[derive(Debug, PartialEq)]
struct Checkpoint {
    rows: usize,
    age_days: MetricValue,
    repeated_key_findings: MetricValue,
    verdict: Verdict,
}

fn checkpoint(policy: &QualityPolicy, report: &ProfileReport) -> Result<Checkpoint> {
    let result = policy.evaluate(report)?;
    let observed = |code| {
        result
            .checks
            .iter()
            .find(|check| check.code == code)
            .and_then(|check| check.observed)
            .with_context(|| format!("missing observation for {code}"))
    };
    Ok(Checkpoint {
        rows: report.execution.rows_processed,
        age_days: observed(CheckCode::MaxDateAge)?,
        repeated_key_findings: observed(CheckCode::ForbidFinding)?,
        verdict: result.verdict,
    })
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = dir.path().join("orders.sqlite");
    let csv = dir.path().join("orders.csv");
    let pool = create_batch(&db).await?;
    let policy = QualityPolicy::new()
        .min_rows(1)
        .max_date_age("received_at", 0)
        .forbid_findings([FindingCode::KeyDuplicates]);

    let query_report = profiler()
        .database(DatabaseConfig {
            connection_string: db.to_str().context("SQLite path must be UTF-8")?.to_owned(),
            load_credentials_from_env: false,
            ..Default::default()
        })
        .analyze_query(QUERY)
        .await?;
    let query = checkpoint(&policy, &query_report)?;

    // Export to the temporary directory to compare the two paths.
    export_batch(&pool, &csv).await?;
    pool.close().await;
    let csv_report = profiler().analyze_file(&csv)?;
    let csv = checkpoint(&policy, &csv_report)?;
    for (source, result) in [("SQLite query", &query), ("CSV export", &csv)] {
        println!(
            "{source}: {} rows, age {}d, {} repeated-key finding(s), verdict: {}",
            result.rows, result.age_days, result.repeated_key_findings, result.verdict
        );
    }
    ensure!(query == csv, "query and CSV checkpoints differ");
    ensure!(
        query.rows == 3
            && query.age_days == MetricValue::Days(0)
            && query.repeated_key_findings == MetricValue::Count(1)
            && query.verdict == Verdict::Fail,
        "expected the fresh batch to be rejected for its repeated order number"
    );
    Ok(())
}
