//! Catch a daily feed that stops receiving rows while its export job stays green.
//!
//! Run with `cargo run --example freshness_guardrail`.

use std::fmt::Write as _;
use std::fs;

use anyhow::{Context, Result, ensure};
use chrono::NaiveDate;
use dataprof::{CheckCode, CheckStatus, MetricValue, Profiler, QualityPolicy, Verdict};

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("receipts.csv");
    let column = "received_at";
    let policy = QualityPolicy::new()
        .max_date_age(column, 0) // The feed must have received something today.
        .max_date_gap(column, 1); // The history must cover each day in its range.

    let mut snapshot = String::from("receipt_id,received_at\nR-1,17/01/2026 06:30\n");
    let drops = [
        ("2026-01-18", Some("18/01/2026 06:30"), 0, Verdict::Pass),
        ("2026-01-19", Some("19/01/2026 06:30"), 0, Verdict::Pass),
        ("2026-01-20", Some("20/01/2026 06:30"), 0, Verdict::Pass),
        ("2026-01-21", None, 1, Verdict::Fail),
    ];

    for (index, (day, arrival, expected_age, expected_verdict)) in drops.into_iter().enumerate() {
        if let Some(arrival) = arrival {
            writeln!(snapshot, "R-{},{}", index + 2, arrival)?;
        }
        // The export succeeds every day, including when it rewrites yesterday's rows.
        fs::write(&path, &snapshot)?;
        let report = Profiler::new()
            .temporal_columns(vec![column.to_owned()])
            .reference_date(NaiveDate::parse_from_str(day, "%Y-%m-%d")?)
            .analyze_file(&path)?;
        let result = policy.evaluate(&report)?;
        let check = |code| {
            result
                .checks
                .iter()
                .find(|check| check.code == code)
                .with_context(|| format!("missing {code} check"))
        };
        let age = check(CheckCode::MaxDateAge)?;
        let gap = check(CheckCode::MaxDateGap)?;
        let (Some(MetricValue::Days(age_days)), Some(MetricValue::Days(gap_days))) =
            (age.observed, gap.observed)
        else {
            anyhow::bail!("{day}: expected an observed age and gap");
        };

        println!(
            "{day}: export succeeded, age {age_days}d, largest gap {gap_days}d, verdict: {}",
            result.verdict
        );
        ensure!(
            gap.status == CheckStatus::Passed && gap_days == 1,
            "{day}: unexpected gap"
        );
        ensure!(
            age_days == expected_age && result.verdict == expected_verdict,
            "{day}: expected age {expected_age}d and verdict {expected_verdict}"
        );
    }

    Ok(())
}
