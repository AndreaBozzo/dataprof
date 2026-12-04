//! Judge an orders extract against the last accepted report.
//!
//! Run with `cargo run --example baseline_checkpoint`.
//! Each run saves its candidate before evaluating the gate. A pass promotes it
//! with a rename. A failed or inconclusive run keeps the candidate for review.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::Path;

use anyhow::{Result, ensure};
use dataprof::{
    GateResult, MetricPack, ProfileReport, Profiler, QualityPolicy, ReportSide, Verdict,
};

const LEGACY_BASELINE: &str =
    include_str!("../python/examples/data/orders_baseline_dataprof_0_12_0.json");

fn orders(start: usize, missing_customers: usize, coupon: bool) -> String {
    let statuses = ["paid", "shipped", "pending", "paid", "shipped"];
    let mut csv = String::from("order_id,customer_id,amount_eur,status");
    if coupon {
        csv.push_str(",coupon_code");
    }
    csv.push('\n');
    for i in 0..20 {
        let customer = if i < missing_customers {
            String::new()
        } else {
            format!("C-{}", 100 + i % 7)
        };
        write!(
            csv,
            "O-{},{},{}.50,{}",
            start + i,
            customer,
            10 + (i * 37) % 90,
            statuses[i % statuses.len()]
        )
        .expect("writing to a String");
        if coupon {
            csv.push(',');
            if i % 4 == 0 {
                csv.push_str("SPRING");
            }
        }
        csv.push('\n');
    }
    csv
}

fn policy() -> QualityPolicy {
    QualityPolicy::new()
        .min_quality_score(85.0)
        .max_null_count("order_id", 0)
        .max_null_percentage("customer_id", 20.0)
        .max_duplicate_rows(0)
        .require_columns(["order_id", "customer_id", "amount_eur", "status"])
        .max_quality_score_drop(2.0)
        .max_null_percentage_increase_any(5.0)
        .forbid_removed_columns()
}

fn accepted_report(path: &Path) -> Result<Option<Vec<u8>>> {
    // A dangling symlink or unreadable baseline is a load error.
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(Some(fs::read(path)?)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn show(result: &GateResult) -> Result<()> {
    println!("  verdict: {}", result.verdict);
    for check in result.violations().chain(result.unevaluated()) {
        let reason = check
            .not_evaluated()
            .map(serde_json::to_value)
            .transpose()?;
        let status = if reason.is_some() {
            "not_evaluated"
        } else {
            "failed"
        };
        let subject = if let Some(column) = &check.column {
            column.clone()
        } else if let Some(dimension) = check.dimension {
            dimension.to_string()
        } else {
            "report".to_owned()
        };
        print!("    {status:<12} [{}] {subject}", check.code);
        if let Some(change) = check.baseline.and_then(|baseline| baseline.change) {
            let change = serde_json::to_string(&change)?;
            let sign = if change.starts_with('-') { "" } else { "+" };
            print!(": changed {sign}{change} points");
        } else if let Some(observed) = check.observed {
            print!(": observed {}", serde_json::to_string(&observed)?);
        }
        if let Some(reason) = reason {
            if let Some(code) = reason["reason"].as_str() {
                print!(" -- {code}");
            }
            if let Some(setting) = reason["definition"].as_str().or(reason["setting"].as_str()) {
                print!(" ({setting})");
            }
        }
        println!();
    }
    if let Some(baseline) = &result.baseline {
        for diagnostic in &baseline.diagnostics {
            println!("    diagnostic   {} {}", diagnostic.code, diagnostic.column);
        }
    }
    Ok(())
}

fn evaluate(
    dir: &Path,
    policy: &QualityPolicy,
    label: &str,
    contents: String,
    profiler: Profiler,
) -> Result<Verdict> {
    let source = dir.join(format!("{label}.csv"));
    let candidate = dir.join("candidate.json");
    let baseline = dir.join("baseline.json");
    fs::write(&source, contents)?;
    let report = profiler
        .identifier_columns(vec!["order_id".to_owned()])
        .analyze_file(&source)?;
    serde_json::to_writer_pretty(File::create(&candidate)?, &report)?;

    let accepted_before = accepted_report(&baseline)?;
    let result = if let Some(bytes) = &accepted_before {
        let accepted: ProfileReport = serde_json::from_slice(bytes)?;
        policy.evaluate_against(&report, &ReportSide::from_report(&accepted))?
    } else {
        policy.evaluate_first_run(&report)?
    };

    let against = if result.baseline_missing {
        "no baseline yet: the rules about change are not applicable"
    } else {
        "against the accepted baseline"
    };
    println!("{label} ({against})");
    show(&result)?;
    if result.passed() {
        fs::rename(candidate, baseline)?;
        println!("  ACCEPT -- candidate promoted to baseline\n");
    } else {
        let action = if result.verdict == Verdict::Fail {
            "REJECT"
        } else {
            "HOLD"
        };
        let kept = if accepted_before.is_some() {
            "unchanged"
        } else {
            "still absent"
        };
        println!("  {action} -- baseline {kept},");
        println!("    candidate.json kept beside the verdict until the next run; a real");
        println!("    pipeline exits non-zero and stores both with the run\n");
        ensure!(
            accepted_report(&baseline)? == accepted_before && candidate.try_exists()?,
            "{label}: the checkpoint lost its candidate or changed the baseline"
        );
    }
    Ok(result.verdict)
}

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let policy = policy();
    let drops = [
        ("day1_broken", orders(1001, 6, false), Verdict::Fail),
        ("day2_clean", orders(1001, 0, false), Verdict::Pass),
        ("day3_clean", orders(2001, 0, false), Verdict::Pass),
        ("day4_slide", orders(3001, 3, false), Verdict::Fail),
        (
            "day5_new_column",
            orders(4001, 0, true),
            Verdict::Inconclusive,
        ),
        (
            "day6_no_quality",
            orders(5001, 0, true),
            Verdict::Inconclusive,
        ),
        (
            "day7_old_baseline",
            orders(2001, 0, false),
            Verdict::Inconclusive,
        ),
    ];

    for (label, contents, expected) in drops {
        let mut profiler = Profiler::new();
        if label == "day6_no_quality" {
            profiler = profiler.metric_packs(vec![MetricPack::Schema, MetricPack::Statistics]);
        }
        if label == "day7_old_baseline" {
            // 0.12.0 did not record its null-token definition.
            fs::write(path.join("baseline.json"), LEGACY_BASELINE)?;
        }
        let verdict = evaluate(path, &policy, label, contents, profiler)?;
        ensure!(
            verdict == expected,
            "{label}: got {verdict}, expected {expected}"
        );
        if label == "day5_new_column" {
            // Simulate a review accepting the new column before the next drop.
            fs::rename(path.join("candidate.json"), path.join("baseline.json"))?;
            println!("  REVIEWED -- coupon_code accepted; candidate committed as baseline\n");
        }
    }
    Ok(())
}
