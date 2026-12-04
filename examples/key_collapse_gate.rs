//! Catch a broken join that assigns every order to the same customer.
//!
//! Run with `cargo run --example key_collapse_gate`.

use std::fmt::Write as _;
use std::fs;
use std::path::Path;

use anyhow::{Context, Result, ensure};
use dataprof::{
    CheckCode, CheckStatus, MetricValue, ProfileReport, Profiler, QualityPolicy, ReportSide,
    Verdict,
};

fn orders(rows: usize, customers: usize, start: usize, broken_join: bool) -> String {
    let mut csv = String::from("order_id,customer_id,amount_eur\n");
    for i in 0..rows {
        let customer = if broken_join { 0 } else { 100 + i % customers };
        writeln!(
            csv,
            "O-{},C-{customer:03},{}.50",
            start + i,
            10 + (i * 37) % 90
        )
        .expect("writing to a String");
    }
    csv
}

fn profile(dir: &Path, label: &str, contents: String) -> Result<ProfileReport> {
    let source = dir.join(format!("{label}.csv"));
    fs::write(&source, contents)?;
    Ok(Profiler::new()
        .identifier_columns(vec!["order_id".to_owned()])
        .source_version(label)
        .analyze_file(&source)?)
}

fn customers(report: &ProfileReport) -> Result<usize> {
    report
        .column_profiles
        .iter()
        .find(|column| column.name == "customer_id")
        .and_then(|column| column.unique_count)
        .context("missing customer distinct count")
}

fn judge(
    label: &str,
    report: &ProfileReport,
    baseline: &ReportSide,
    policy: &QualityPolicy,
) -> Result<Verdict> {
    let result = policy.evaluate_against(report, baseline)?;
    let verdict = result.verdict;
    let score = report.quality_score().context("missing quality score")?;
    println!(
        "{label}: {} rows, {} distinct customers",
        report.execution.rows_processed,
        customers(report)?
    );
    println!("  quality score {score:.1}, verdict: {verdict}");

    let check = result
        .checks
        .iter()
        .find(|check| check.code == CheckCode::MaxDistinctDrop)
        .context("missing distinct drop check")?;
    let reading = check.baseline.context("missing distinct drop baseline")?;
    let before = reading
        .observed
        .context("missing baseline distinct count")?;
    let after = check.observed.context("missing candidate distinct count")?;
    let Some(MetricValue::Percentage(change)) = reading.change else {
        anyhow::bail!("missing distinct count change");
    };
    let status = match check.status {
        CheckStatus::Passed => "passed",
        CheckStatus::Failed => "failed",
        _ => anyhow::bail!("distinct drop check did not reach a decision"),
    };
    println!(
        "  {status:<8} [{}] customer_id: {before} -> {after} ({change:+.1}%)",
        check.code
    );

    let reports = &result
        .baseline
        .as_ref()
        .context("missing baseline comparison")?
        .reports;
    let [today, before] = [&reports.b, &reports.a].map(|side| {
        side.source_identity
            .as_ref()
            .and_then(|id| id.version.as_deref())
            .context("missing source version")
    });
    println!("  compared {} with {}\n", today?, before?);
    Ok(verdict)
}

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let baseline = profile(path, "monday", orders(200, 40, 1001, false))?;
    println!(
        "monday (baseline): {} rows, {} distinct customers\n",
        baseline.execution.rows_processed,
        customers(&baseline)?
    );

    let absolute_and_score = QualityPolicy::new()
        .min_quality_score(85.0)
        .max_null_percentage("customer_id", 5.0)
        .max_duplicate_rows(0)
        .max_quality_score_drop(2.0);
    let policy = absolute_and_score
        .clone()
        .max_distinct_drop("customer_id", 10.0);

    // The quiet day retains its distinct share. The busy day gains customers.
    // Only the broken join loses customers without losing orders.
    let tuesday = profile(path, "tuesday", orders(100, 20, 2001, false))?;
    let wednesday = profile(path, "wednesday", orders(300, 60, 3001, false))?;
    let thursday = profile(path, "thursday", orders(200, 40, 4001, true))?;
    let baseline = ReportSide::from_report(&baseline);
    for (label, report, expected) in [
        ("tuesday", &tuesday, Verdict::Pass),
        ("wednesday", &wednesday, Verdict::Pass),
        ("thursday", &thursday, Verdict::Fail),
    ] {
        let verdict = judge(label, report, &baseline, &policy)?;
        ensure!(
            verdict == expected,
            "{label}: got {verdict}, expected {expected}"
        );
    }

    let verdict = absolute_and_score
        .evaluate_against(&thursday, &baseline)?
        .verdict;
    println!("thursday without max_distinct_drop: {verdict}");
    ensure!(
        verdict == Verdict::Pass,
        "Thursday should pass without the distinct rule"
    );
    Ok(())
}
