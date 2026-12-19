//! Per-column baseline rules pair a column whose header was only trimmed (#1631).
//!
//! `python/tests/test_baseline_trimmed_names.py` is the Python twin.

use std::io::Write;

use dataprof::{
    Check, CheckCode, CheckStatus, GateResult, NaiveDate, NotEvaluated, ProfileReport, Profiler,
    QualityPolicy, ReportSide, Verdict,
};
use serde_json::Value;

fn day(text: &str) -> NaiveDate {
    NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap()
}

fn profile_csv(contents: &str, reference_date: Option<&str>) -> ProfileReport {
    let mut file = tempfile::Builder::new().suffix(".csv").tempfile().unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    let mut profiler = Profiler::new();
    if let Some(date) = reference_date {
        profiler = profiler.reference_date(day(date));
    }
    profiler.analyze_file(file.path()).unwrap()
}

fn against(policy: &QualityPolicy, report: &ProfileReport, baseline: &ProfileReport) -> GateResult {
    policy
        .evaluate_against(report, &ReportSide::from_report(baseline))
        .unwrap()
}

fn only_check(result: &GateResult, code: CheckCode) -> &Check {
    let mut iter = result.checks.iter().filter(|check| check.code == code);
    let check = iter
        .next()
        .unwrap_or_else(|| panic!("no {code} check in result"));
    assert!(iter.next().is_none(), "expected one {code} check");
    check
}

#[derive(Clone, Copy)]
struct RuleCase {
    label: &'static str,
    code: CheckCode,
    base_name: &'static str,
    cur_name: &'static str,
    base_rows: &'static str,
    cur_rows: &'static str,
    ref_date: Option<&'static str>,
}

fn rule_for(case: RuleCase, column: &str) -> QualityPolicy {
    match case.code {
        CheckCode::ForbidValueChanges => QualityPolicy::new().forbid_value_changes([column]),
        CheckCode::MaxNullPercentageIncrease => {
            QualityPolicy::new().max_null_percentage_increase(column, 0.0)
        }
        CheckCode::MaxNullCountIncrease => QualityPolicy::new().max_null_count_increase(column, 0),
        CheckCode::MaxDistinctDrop => QualityPolicy::new().max_distinct_drop(column, 0.0),
        CheckCode::ForbidDateRegression => QualityPolicy::new().forbid_date_regression([column]),
        CheckCode::MaxDateLagIncrease => QualityPolicy::new().max_date_lag_increase(column, 0),
        other => panic!("unexpected code {other}"),
    }
}

fn failing_rules() -> Vec<RuleCase> {
    vec![
        RuleCase {
            label: "forbid_value_changes",
            code: CheckCode::ForbidValueChanges,
            base_name: "GDP",
            cur_name: "GDP",
            base_rows: "1948,422621\n1949,430000\n",
            cur_rows: "1948,455134\n1949,430000\n",
            ref_date: None,
        },
        RuleCase {
            label: "max_null_percentage_increase",
            code: CheckCode::MaxNullPercentageIncrease,
            base_name: "GDP",
            cur_name: "GDP",
            base_rows: "1948,10\n1949,20\n1950,30\n1951,40\n",
            cur_rows: "1948,10\n1949,\n1950,30\n1951,40\n",
            ref_date: None,
        },
        RuleCase {
            label: "max_null_count_increase",
            code: CheckCode::MaxNullCountIncrease,
            base_name: "GDP",
            cur_name: "GDP",
            base_rows: "1948,10\n1949,20\n1950,30\n1951,40\n",
            cur_rows: "1948,10\n1949,\n1950,30\n1951,40\n",
            ref_date: None,
        },
        RuleCase {
            label: "max_distinct_drop",
            code: CheckCode::MaxDistinctDrop,
            base_name: "GDP",
            cur_name: "GDP",
            base_rows: "1,a\n2,b\n3,c\n4,d\n",
            cur_rows: "1,a\n2,a\n3,a\n4,a\n",
            ref_date: None,
        },
        RuleCase {
            label: "forbid_date_regression",
            code: CheckCode::ForbidDateRegression,
            base_name: "published_at",
            cur_name: "published_at",
            base_rows: "1,2026-06-01\n2,2026-06-10\n",
            cur_rows: "1,2026-06-01\n2,2026-06-05\n",
            ref_date: Some("2026-06-12"),
        },
        RuleCase {
            label: "max_date_lag_increase",
            code: CheckCode::MaxDateLagIncrease,
            base_name: "published_at",
            cur_name: "published_at",
            base_rows: "1,2026-06-01\n2,2026-06-10\n",
            cur_rows: "1,2026-06-01\n2,2026-06-05\n",
            ref_date: Some("2026-06-12"),
        },
    ]
}

fn csv_with_header(header: &str, rows: &str) -> String {
    format!("year,{header}\n{rows}")
}

#[test]
fn every_per_column_baseline_rule_pairs_trimmed_headers_in_both_directions() {
    let paddings = [
        ("leading_space", " "),
        ("trailing_space", " "),
        ("tab", "\t"),
    ];
    let mut wrong = Vec::new();
    for rule in failing_rules() {
        for (pad_kind, pad) in paddings {
            let padded_base = match pad_kind {
                "leading_space" => format!("{pad}{}", rule.base_name),
                "trailing_space" => format!("{}{pad}", rule.base_name),
                _ => format!("{pad}{}{pad}", rule.base_name),
            };
            for (direction, base_header, cur_header) in [
                ("baseline_padded", padded_base.as_str(), rule.cur_name),
                ("current_padded", rule.base_name, padded_base.as_str()),
            ] {
                let baseline =
                    profile_csv(&csv_with_header(base_header, rule.base_rows), rule.ref_date);
                let current =
                    profile_csv(&csv_with_header(cur_header, rule.cur_rows), rule.ref_date);
                let policy = rule_for(rule, cur_header);
                let result = against(&policy, &current, &baseline);
                let check = only_check(&result, rule.code);
                let json: Value = serde_json::to_value(check).unwrap();
                let disclosed = json.get("baseline_column").and_then(Value::as_str);
                if result.verdict != Verdict::Fail
                    || check.status != CheckStatus::Failed
                    || check.column.as_deref() != Some(cur_header)
                    || check.baseline_column.as_deref() != Some(base_header)
                    || disclosed != Some(base_header)
                {
                    wrong.push(format!(
                        "({}, {pad_kind}, {direction}): verdict={:?} status={:?} col={:?} baseline_col={:?} json={json}",
                        rule.label,
                        result.verdict,
                        check.status,
                        check.column,
                        check.baseline_column
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn ambiguous_trimmed_match_stays_not_evaluated_and_names_both_candidates() {
    let mut wrong = Vec::new();
    for rule in failing_rules() {
        let cand_a = format!(" {}", rule.base_name);
        let cand_b = format!("{} ", rule.base_name);
        let base_csv = format!(
            "year,{cand_a},{cand_b}\n{}",
            rule.base_rows
                .lines()
                .map(|line| {
                    let (_, val) = line.split_once(',').unwrap();
                    format!("{line},{val}\n")
                })
                .collect::<String>()
        );
        let baseline = profile_csv(&base_csv, rule.ref_date);
        let current = profile_csv(
            &csv_with_header(rule.cur_name, rule.cur_rows),
            rule.ref_date,
        );
        let result = against(&rule_for(rule, rule.cur_name), &current, &baseline);
        let check = only_check(&result, rule.code);
        let json: Value = serde_json::to_value(check).unwrap();
        let has_both = check.message.contains(&format!("{cand_a:?}"))
            && check.message.contains(&format!("{cand_b:?}"));
        if result.verdict != Verdict::Inconclusive
            || check.not_evaluated() != Some(&NotEvaluated::NotInBaseline)
            || check.baseline_column.is_some()
            || json.get("baseline_column").is_some()
            || !has_both
        {
            wrong.push(format!(
                "({}): verdict={:?} status={:?} baseline_col={:?} msg={:?}",
                rule.label, result.verdict, check.status, check.baseline_column, check.message
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn exact_match_wins_and_carries_no_baseline_column_disclosure() {
    let mut wrong = Vec::new();
    for rule in failing_rules() {
        // Baseline has both exact name (matching current rows so the rule passes)
        // and padded name (with the differing rows that would fail if paired).
        let padded = format!(" {}", rule.base_name);
        let base_lines: Vec<&str> = rule.base_rows.lines().collect();
        let cur_lines: Vec<&str> = rule.cur_rows.lines().collect();
        let mut base_csv = format!("year,{},{padded}\n", rule.base_name);
        for (cur_line, old_line) in cur_lines.iter().zip(base_lines.iter()) {
            let (_, old_val) = old_line.split_once(',').unwrap();
            base_csv.push_str(&format!("{cur_line},{old_val}\n"));
        }
        let baseline = profile_csv(&base_csv, rule.ref_date);
        let current = profile_csv(
            &csv_with_header(rule.cur_name, rule.cur_rows),
            rule.ref_date,
        );
        let result = against(&rule_for(rule, rule.cur_name), &current, &baseline);
        let check = only_check(&result, rule.code);
        let json: Value = serde_json::to_value(check).unwrap();
        if result.verdict != Verdict::Pass
            || check.status != CheckStatus::Passed
            || check.baseline_column.is_some()
            || json.get("baseline_column").is_some()
        {
            wrong.push(format!(
                "({}): verdict={:?} status={:?} baseline_col={:?} json={json}",
                rule.label, result.verdict, check.status, check.baseline_column
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn naming_old_padded_header_remains_column_not_profiled() {
    let baseline = profile_csv("year, GDP\n1948,422621\n", None);
    let current = profile_csv("year,GDP\n1948,455134\n", None);
    let result = against(
        &QualityPolicy::new().forbid_value_changes([" GDP"]),
        &current,
        &baseline,
    );
    let check = only_check(&result, CheckCode::ForbidValueChanges);
    assert_eq!(result.verdict, Verdict::Inconclusive);
    assert_eq!(
        check.not_evaluated(),
        Some(&NotEvaluated::ColumnNotProfiled)
    );
    assert_eq!(check.baseline_column, None);
    assert_eq!(
        serde_json::to_value(check).unwrap().get("baseline_column"),
        None
    );
}

#[test]
fn column_set_rules_still_treat_a_trimmed_header_as_removed_and_added() {
    let baseline = profile_csv("year, GDP\n1948,422621\n", None);
    let current = profile_csv("year,GDP\n1948,455134\n", None);
    let result = against(
        &QualityPolicy::new()
            .forbid_removed_columns()
            .forbid_added_columns(),
        &current,
        &baseline,
    );
    assert_eq!(result.verdict, Verdict::Fail);
    let removed = result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ForbidRemovedColumn && c.column.as_deref() == Some(" GDP"))
        .expect("removed check for ' GDP'");
    assert_eq!(removed.status, CheckStatus::Failed);
    assert_eq!(removed.baseline_column, None);

    let added = result
        .checks
        .iter()
        .find(|c| c.code == CheckCode::ForbidAddedColumn && c.column.as_deref() == Some("GDP"))
        .expect("added check for 'GDP'");
    assert_eq!(added.status, CheckStatus::Failed);
    assert_eq!(added.baseline_column, None);
}

/// A wildcard rule reads a trimmed pair as it reads a shared column, and a
/// trimmed name that matches two baseline columns is reported, not dropped.
#[test]
fn wildcard_rules_read_trimmed_pairs() {
    let mut wrong = Vec::new();
    let policies: [(&str, CheckCode, QualityPolicy); 3] = [
        (
            "max_null_percentage_increase",
            CheckCode::MaxNullPercentageIncrease,
            QualityPolicy::new().max_null_percentage_increase_any(0.0),
        ),
        (
            "max_null_count_increase",
            CheckCode::MaxNullCountIncrease,
            QualityPolicy::new().max_null_count_increase_any(0),
        ),
        (
            "max_distinct_drop",
            CheckCode::MaxDistinctDrop,
            QualityPolicy::new().max_distinct_drop_any(0.0),
        ),
    ];
    for (base_header, cur_header) in [("id, GDP", "id,GDP"), ("id,GDP", "id,GDP\t")] {
        let baseline = profile_csv(&format!("{base_header}\n1,10\n2,20\n3,30\n4,40\n"), None);
        let current = profile_csv(&format!("{cur_header}\n1,10\n2,\n3,10\n4,10\n"), None);
        for (label, code, policy) in &policies {
            let result = against(policy, &current, &baseline);
            let paired: Vec<&Check> = result
                .checks
                .iter()
                .filter(|check| check.code == *code && check.column.as_deref() != Some("id"))
                .collect();
            match paired.as_slice() {
                [check]
                    if check.status == CheckStatus::Failed
                        && check.baseline_column.as_deref()
                            == Some(base_header.split(',').nth(1).unwrap()) => {}
                other => wrong.push(format!(
                    "{label} {base_header:?} -> {cur_header:?}: {:?}",
                    other
                        .iter()
                        .map(|c| (
                            c.column.clone(),
                            c.status.clone(),
                            c.baseline_column.clone()
                        ))
                        .collect::<Vec<_>>()
                )),
            }
        }
    }
    // Two baseline columns trim to the current name: not evaluated, not left out.
    let baseline = profile_csv("id, GDP,GDP \n1,10,10\n2,20,20\n", None);
    let current = profile_csv("id,GDP\t\n1,10\n2,20\n", None);
    for (label, code, policy) in &policies {
        let result = against(policy, &current, &baseline);
        let ambiguous = result.checks.iter().any(|check| {
            check.code == *code
                && check.status == CheckStatus::NotEvaluated(NotEvaluated::NotInBaseline)
                && check.message.contains("\" GDP\"")
        });
        if !ambiguous {
            wrong.push(format!("{label}: ambiguous trimmed match left out"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Promotion carries a frozen feed's lag across a trimmed header, as it does
/// across an unchanged one, so the next run's lag is measured from it.
#[test]
fn promotion_carries_the_lag_of_a_trimmed_pair() {
    let mut wrong = Vec::new();
    for (base_header, cur_header) in [
        (" published_at", "published_at"),
        ("published_at", "published_at "),
    ] {
        let rows = "2026-06-08\n2026-06-10\n";
        // Lag 2 in the baseline; the newest date does not move, so lag 3 now.
        let baseline = profile_csv(&format!("{base_header}\n{rows}"), Some("2026-06-12"));
        let current = profile_csv(&format!("{cur_header}\n{rows}"), Some("2026-06-13"));
        let promoted = current.for_promotion(&ReportSide::from_report(&baseline));
        let lag = promoted
            .date_lag_days
            .as_ref()
            .and_then(|lags| lags.get(cur_header))
            .copied();
        if lag != Some(2) {
            wrong.push(format!(
                "{base_header:?} -> {cur_header:?}: promoted lag {lag:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn promotion_reads_a_repeated_identical_name_as_one_column() {
    // A report rebuilt from a document can repeat a name; the gate reads the
    // first profile, so promotion must not call that name ambiguous.
    let rows = "2026-06-08\n2026-06-10\n";
    let baseline = profile_csv(&format!("published_at\n{rows}"), Some("2026-06-12"));
    let current = profile_csv(&format!(" published_at\n{rows}"), Some("2026-06-13"));
    let mut document = serde_json::to_value(&current).unwrap();
    let profiles = document["column_profiles"].as_array_mut().unwrap();
    profiles.push(profiles[0].clone());
    let current: ProfileReport = serde_json::from_value(document).unwrap();
    let promoted = current.for_promotion(&ReportSide::from_report(&baseline));
    let lag = promoted
        .date_lag_days
        .as_ref()
        .and_then(|lags| lags.get(" published_at"))
        .copied();
    assert_eq!(lag, Some(2));
}

#[test]
fn ambiguous_current_names_never_share_baseline_evidence() {
    let mut wrong = Vec::new();
    for rule in failing_rules() {
        for (old, left, right) in [
            ("sku  ", "sku", " sku"),
            ("sku", " sku", "sku "),
            (" sku ", " sku", "sku "),
        ] {
            let baseline = profile_csv(&csv_with_header(old, rule.base_rows), rule.ref_date);
            let rows = rule
                .cur_rows
                .lines()
                .map(|line| format!("{line},{}\n", line.split_once(',').unwrap().1))
                .collect::<String>();
            let current = profile_csv(&format!("year,{left},{right}\n{rows}"), rule.ref_date);
            let mut policies = vec![(rule_for(rule, left), 1), (rule_for(rule, right), 1)];
            match rule.code {
                CheckCode::MaxNullCountIncrease => {
                    policies.push((QualityPolicy::new().max_null_count_increase_any(0), 2))
                }
                CheckCode::MaxNullPercentageIncrease => policies.push((
                    QualityPolicy::new().max_null_percentage_increase_any(0.0),
                    2,
                )),
                CheckCode::MaxDistinctDrop => {
                    policies.push((QualityPolicy::new().max_distinct_drop_any(0.0), 2))
                }
                _ => {}
            }
            for (policy, count) in policies {
                let result = against(&policy, &current, &baseline);
                let matches = result
                    .checks
                    .iter()
                    .filter(|c| {
                        c.not_evaluated() == Some(&NotEvaluated::NotInBaseline)
                            && c.baseline_column.is_none()
                            && [left, right]
                                .iter()
                                .all(|n| c.message.contains(&format!("{n:?}")))
                    })
                    .count();
                if matches != count || result.verdict != Verdict::Inconclusive {
                    wrong.push((rule.label, old, count, result.verdict, matches));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}
